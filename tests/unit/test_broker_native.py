"""Tests del par nativo de broker sobre TCP real."""
import asyncio
import itertools
import time

import pytest

from broker.client import BrokerClient
from broker.server import BrokerServer
from broker.store import BrokerStore
from common.errors import PlatformError
from common.ids import new_id
from common.replication import ReplicatedNode
from common.transport import RpcClient

TIMINGS = {
    "heartbeat_s": 0.05,
    "dead_after_s": 0.15,
    "promote_after_s": 0.2,
    "mirror_timeout_s": 0.2,
    "dial_retry_s": 0.05,
}

_mirror_ports = itertools.count(7800)


def _next_mirror_port() -> int:
    return next(_mirror_ports)


async def wait_until(predicate, timeout_s: float = 2.0, interval: float = 0.02) -> None:
    """Sondea una condición hasta que se cumpla o venza el plazo."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condición no alcanzada antes del timeout")
        await asyncio.sleep(interval)


def make_envelope(
    to_capability: str = "cap.test",
    message_id: str | None = None,
    **extra,
) -> dict:
    """Envelope mínimo con destino para el naming de DLQ."""
    envelope = {
        "message_id": message_id or new_id(),
        "envelope_type": "request",
        "from_agent_id": "test-producer",
        "to_capability": to_capability,
        "payload": {"valor": 1},
        "correlation_id": new_id(),
    }
    envelope.update(extra)
    return envelope


async def build_pair(
    tmp_path,
    reaper_primary: bool = True,
    reaper_interval_s: float = 0.05,
    reaper_standby: bool = False,
):
    store1 = BrokerStore(db_path=str(tmp_path / "data" / "broker-1.db"))
    store2 = BrokerStore(db_path=str(tmp_path / "data" / "broker-2.db"))

    mirror_port1 = _next_mirror_port()
    mirror_port2 = _next_mirror_port()

    server1 = BrokerServer(
        store1,
        host="127.0.0.1",
        port=0,
        clock=time.time,
        start_reaper=reaper_primary,
        reaper_interval_s=reaper_interval_s,
    )
    server2 = BrokerServer(
        store2,
        host="127.0.0.1",
        port=0,
        clock=time.time,
        start_reaper=reaper_standby,
        reaper_interval_s=reaper_interval_s,
    )

    node1 = ReplicatedNode(
        "broker",
        1,
        0,
        mirror_port1,
        ("127.0.0.1", mirror_port2),
        mutate=server1.mutate,
        apply_transition=server1.apply_transition,
        snapshot=server1.snapshot,
        restore_snapshot=server1.restore_snapshot,
        term_path=str(tmp_path / "data" / "broker-1.term"),
        **TIMINGS,
    )
    node2 = ReplicatedNode(
        "broker",
        2,
        0,
        mirror_port2,
        ("127.0.0.1", mirror_port1),
        mutate=server2.mutate,
        apply_transition=server2.apply_transition,
        snapshot=server2.snapshot,
        restore_snapshot=server2.restore_snapshot,
        term_path=str(tmp_path / "data" / "broker-2.term"),
        **TIMINGS,
    )
    server1.attach_node(node1)
    server2.attach_node(node2)

    try:
        await server1.start()
        await server2.start()
        await wait_until(
            lambda: node1.role == "primary"
            and node2.role == "standby"
            and node1._peer_link is not None
        )
    except BaseException:
        await server1.stop()
        await server2.stop()
        await node1.stop()
        await node2.stop()
        raise

    address1 = ("127.0.0.1", server1.port)
    address2 = ("127.0.0.1", server2.port)
    client = BrokerClient([address1, address2], timeout_s=1.0)
    servers = (server1, server2)
    nodes = (node1, node2)
    stores = (store1, store2)
    return servers, nodes, stores, client


async def close_pair(servers, nodes, client) -> None:
    await client.close()
    for server in reversed(servers):
        await server.stop()
    for node in reversed(nodes):
        await node.stop()


@pytest.mark.asyncio
async def test_publish_ack_implies_replicated(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        envelope = make_envelope(to_capability="cap.pub")
        message_id = await client.publish("q.pub", envelope)

        row = stores[1].get_message(message_id)
        assert row is not None
        assert row["queue"] == "q.pub"
        assert row["status"] == "PENDING"
        assert row["attempts"] == 0
        assert row["delivery_id"] is None
        assert row["visible_at"] is None
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_consume_ack_flow_over_rpc(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        envelope = make_envelope(to_capability="cap.flow")
        message_id = await client.publish("q.flow", envelope)

        consumed = await client.consume("q.flow")
        assert consumed is not None
        assert consumed["attempts"] == 0
        assert consumed["envelope"]["message_id"] == message_id
        delivery_id = consumed["delivery_id"]
        assert isinstance(delivery_id, str) and delivery_id

        await client.ack("q.flow", delivery_id)
        assert stores[1].get_message(message_id)["status"] == "ACKED"
        assert await client.consume("q.flow") is None
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_nack_requeues_then_dlq(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        envelope = make_envelope(to_capability="cap.nack")
        message_id = await client.publish("q.nack", envelope)

        first = await client.consume("q.nack")
        assert first["attempts"] == 0
        await client.nack("q.nack", first["delivery_id"])
        row = stores[1].get_message(message_id)
        assert row["status"] == "PENDING" and row["attempts"] == 1
        assert row["queue"] == "q.nack"

        second = await client.consume("q.nack")
        assert second["attempts"] == 1
        await client.nack("q.nack", second["delivery_id"])
        row = stores[1].get_message(message_id)
        assert row["status"] == "PENDING" and row["attempts"] == 2

        third = await client.consume("q.nack")
        assert third["attempts"] == 2
        await client.nack("q.nack", third["delivery_id"])

        row = stores[1].get_message(message_id)
        assert row["status"] == "DLQ"
        assert row["attempts"] == 3
        assert row["queue"] == "dlq.cap.nack"
        assert row["delivery_id"] is None
        assert await client.consume("q.nack") is None
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_reaper_expires_in_flight_message(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        envelope = make_envelope(to_capability="cap.reaper")
        message_id = await client.publish("q.reaper", envelope)

        consumed = await client.consume("q.reaper")
        assert consumed is not None and consumed["attempts"] == 0
        assert stores[1].get_message(message_id)["status"] == "IN_FLIGHT"

        real_clock = servers[0].clock
        servers[0].clock = lambda: real_clock() + 35.0

        await wait_until(
            lambda: stores[1].get_message(message_id)["status"] == "PENDING"
            and stores[1].get_message(message_id)["attempts"] == 1
        )
        assert stores[0].get_message(message_id)["status"] == "PENDING"

        retried = await client.consume("q.reaper")
        assert retried is not None
        assert retried["attempts"] == 1
        assert retried["envelope"]["message_id"] == message_id
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_standby_reaper_does_not_expire_messages(tmp_path):
    servers, nodes, stores, client = await build_pair(
        tmp_path,
        reaper_primary=False,
        reaper_standby=True,
        reaper_interval_s=0.02,
    )
    try:
        base = time.time()
        servers[0].clock = lambda: base
        servers[1].clock = lambda: base

        envelope = make_envelope(to_capability="cap.standby-reaper")
        message_id = await client.publish("q.standby-reaper", envelope)
        consumed = await client.consume("q.standby-reaper")
        assert consumed is not None
        assert stores[0].get_message(message_id)["status"] == "IN_FLIGHT"

        # El reloj ya superó el visibility timeout, pero solo el standby corre
        # una tarea de reaper y su guarda de rol debe impedir la mutación.
        servers[0].clock = lambda: base + 60
        servers[1].clock = lambda: base + 60
        await asyncio.sleep(0.2)

        assert stores[0].get_message(message_id)["status"] == "IN_FLIGHT"
        assert stores[1].get_message(message_id)["status"] == "IN_FLIGHT"
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_reaper_dlq_after_three_expirations(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        envelope = make_envelope(to_capability="cap.expire")
        message_id = await client.publish("q.expire", envelope)

        real_clock = servers[0].clock
        offset = 0.0

        def advanced_clock() -> float:
            return real_clock() + offset

        servers[0].clock = advanced_clock

        for cycle in range(3):
            consumed = await client.consume("q.expire")
            assert consumed is not None
            assert consumed["attempts"] == cycle
            offset += 35.0
            expected_status = "DLQ" if cycle == 2 else "PENDING"
            expected_attempts = cycle + 1
            await wait_until(
                lambda status=expected_status, attempts=expected_attempts: (
                    stores[1].get_message(message_id)["status"] == status
                    and stores[1].get_message(message_id)["attempts"] == attempts
                )
            )

        row = stores[1].get_message(message_id)
        assert row["status"] == "DLQ"
        assert row["attempts"] == 3
        assert row["queue"] == "dlq.cap.expire"
        assert await client.consume("q.expire") is None
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_standby_rejects_consume_with_unavailable(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    failover_client = None
    try:
        envelope = make_envelope(to_capability="cap.standby")
        await client.publish("q.standby", envelope)

        address1 = ("127.0.0.1", servers[0].port)
        address2 = ("127.0.0.1", servers[1].port)
        standby_rpc = RpcClient(address2, timeout_s=1.0)
        try:
            with pytest.raises(PlatformError) as exc:
                await standby_rpc.call("consume", "q.standby")
            assert exc.value.code == "UNAVAILABLE"
        finally:
            await standby_rpc.close()

        # Arranca en la dirección standby para forzar el failover al primario.
        failover_client = BrokerClient(
            [address2, address1], timeout_s=1.0
        )
        consumed = await failover_client.consume("q.standby")
        assert consumed is not None
        assert consumed["attempts"] == 0
        assert consumed["envelope"]["message_id"] == envelope["message_id"]
    finally:
        if failover_client is not None:
            await failover_client.close()
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_failover_after_primary_death_queues_intact(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    replacement_node = None
    failover_client = None
    try:
        address1 = ("127.0.0.1", servers[0].port)
        address2 = ("127.0.0.1", servers[1].port)
        queue = "q.failover"
        published_ids = []
        for _ in range(3):
            envelope = make_envelope(to_capability="cap.failover")
            published_ids.append(await client.publish(queue, envelope))

        await servers[0].stop()
        await nodes[0].stop()
        await wait_until(
            lambda: nodes[1].role == "primary" and nodes[1].term == 1
        )

        replacement_store = BrokerStore(
            db_path=str(tmp_path / "data" / "broker-1-replacement.db")
        )
        replacement_server = BrokerServer(replacement_store)
        replacement_node = ReplicatedNode(
            "broker",
            1,
            0,
            _next_mirror_port(),
            ("127.0.0.1", nodes[1].mirror_bound_port),
            mutate=replacement_server.mutate,
            apply_transition=replacement_server.apply_transition,
            snapshot=replacement_server.snapshot,
            restore_snapshot=replacement_server.restore_snapshot,
            term_path=str(tmp_path / "data" / "broker-1-replacement.term"),
            **TIMINGS,
        )
        replacement_server.attach_node(replacement_node)
        await replacement_node.start()
        await wait_until(
            lambda: replacement_node.term == 1
            and nodes[1]._peer_link is not None
            and nodes[1]._peer_link.peer_index == 1
        )

        snapshot_ids = {row["message_id"] for row in replacement_store.list_messages()}
        assert snapshot_ids == set(published_ids)
        assert all(
            row["status"] == "PENDING"
            for row in replacement_store.list_messages()
        )

        failover_client = BrokerClient([address1, address2], timeout_s=1.0)
        consumed = await failover_client.consume(queue)
        assert consumed is not None
        message_id = consumed["envelope"]["message_id"]
        await failover_client.ack(queue, consumed["delivery_id"])

        assert stores[1].get_message(message_id)["status"] == "ACKED"
        assert replacement_store.get_message(message_id)["status"] == "ACKED"
    finally:
        if failover_client is not None:
            await failover_client.close()
        if replacement_node is not None:
            await replacement_node.stop()
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_stats_and_list_messages_served(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        ids = []
        for _ in range(2):
            envelope = make_envelope(to_capability="cap.stats")
            ids.append(await client.publish("q.stats", envelope))
        other = make_envelope(to_capability="cap.other")
        other_id = await client.publish("q.other", other)

        stats = await client.stats()
        assert stats["q.stats"]["PENDING"] == 2
        assert stats["q.other"]["PENDING"] == 1

        listed = await client.list_messages(queue="q.stats")
        assert {row["message_id"] for row in listed} == set(ids)
        assert all(row["queue"] == "q.stats" for row in listed)
        assert all(row["status"] == "PENDING" for row in listed)

        limited = await client.list_messages(limit=1)
        assert len(limited) == 1
        assert limited[0]["message_id"] in {*ids, other_id}
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_health_reports_role_term_pid(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path)
    try:
        health = await client.health()
        assert health["service"] == "broker"
        assert health["status"] == "healthy"
        assert health["role"] == "primary"
        assert isinstance(health["term"], int) and not isinstance(health["term"], bool)
        assert health["pid"] > 0
        assert isinstance(health["stats"], dict)
    finally:
        await close_pair(servers, nodes, client)
