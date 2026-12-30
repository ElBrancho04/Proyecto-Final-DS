"""Tests del par nativo de identidad sobre TCP real."""
import asyncio
import itertools
import time
import uuid

import pytest

from common.errors import PlatformError
from common.models import Claims
from common.replication import ReplicatedNode
from common.transport import FailoverRpcClient
from identity.client import IdentityClient
from identity.server import IdentityServer
from identity.service import IdentityService
from identity.store import STATUS_ACTIVE, STATUS_DEACTIVATED

SECRET = "test-secret-32-bytes-for-hs256-rfc7518"
TIMINGS = {
    "heartbeat_s": 0.05,
    "dead_after_s": 0.15,
    "promote_after_s": 0.2,
    "mirror_timeout_s": 0.2,
    "dial_retry_s": 0.05,
}

_mirror_ports = itertools.count(7600)


def _next_mirror_port() -> int:
    return next(_mirror_ports)


async def wait_until(predicate, timeout_s: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condición no alcanzada antes del timeout")
        await asyncio.sleep(0.01)


async def build_pair(tmp_path):
    service1 = IdentityService(
        db_path=str(tmp_path / "identity-1.db"), secret=SECRET
    )
    service2 = IdentityService(
        db_path=str(tmp_path / "identity-2.db"), secret=SECRET
    )

    mirror_port1 = _next_mirror_port()
    mirror_port2 = _next_mirror_port()

    node1 = ReplicatedNode(
        "identity",
        1,
        0,
        mirror_port1,
        ("127.0.0.1", mirror_port2),
        mutate=service1.mutate,
        apply_transition=service1.apply_transition,
        snapshot=service1.snapshot,
        restore_snapshot=service1.restore_snapshot,
        term_path=str(tmp_path / "identity-1.term"),
        **TIMINGS,
    )
    node2 = ReplicatedNode(
        "identity",
        2,
        0,
        mirror_port2,
        ("127.0.0.1", mirror_port1),
        mutate=service2.mutate,
        apply_transition=service2.apply_transition,
        snapshot=service2.snapshot,
        restore_snapshot=service2.restore_snapshot,
        term_path=str(tmp_path / "identity-2.term"),
        **TIMINGS,
    )
    server1 = IdentityServer(service1, node1, host="127.0.0.1", port=0)
    server2 = IdentityServer(service2, node2, host="127.0.0.1", port=0)

    await node1.start()
    await node2.start()
    await server1.start()
    await server2.start()

    try:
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
    client = FailoverRpcClient([address1, address2], timeout_s=1.0, connect_timeout_s=0.2)
    return {
        "service1": service1,
        "service2": service2,
        "node1": node1,
        "node2": node2,
        "server1": server1,
        "server2": server2,
        "address1": address1,
        "address2": address2,
        "client": client,
    }


async def close_pair(pair) -> None:
    await pair["client"].close()
    await pair["server1"].stop()
    await pair["server2"].stop()
    await pair["node1"].stop()
    await pair["node2"].stop()


@pytest.mark.asyncio
async def test_register_mirrors_to_standby(tmp_path):
    pair = await build_pair(tmp_path)
    try:
        result = await pair["client"].call("register_agent", "echo")

        assert uuid.UUID(result["agent_id"]).version == 7
        assert result["token"]
        assert result["expires_at"] > time.time()

        primary_row = pair["service1"].store.get_agent(result["agent_id"])
        standby_row = pair["service2"].store.get_agent(result["agent_id"])
        assert primary_row is not None
        assert standby_row == primary_row
        assert standby_row["name"] == "echo"
        assert standby_row["status"] == STATUS_ACTIVE
    finally:
        await close_pair(pair)


@pytest.mark.asyncio
async def test_deactivate_rejects_heartbeat(tmp_path):
    pair = await build_pair(tmp_path)
    try:
        result = await pair["client"].call("register_agent", "echo")
        agent_id = result["agent_id"]

        await pair["client"].call("deactivate_agent", agent_id)
        assert pair["service2"].store.get_agent(agent_id)["status"] == STATUS_DEACTIVATED

        with pytest.raises(PlatformError) as exc:
            await pair["client"].call("heartbeat", agent_id, result["token"])
        assert exc.value.code == "AUTH_ERROR"
    finally:
        await close_pair(pair)


@pytest.mark.asyncio
async def test_failover_after_primary_death(tmp_path):
    pair = await build_pair(tmp_path)
    replacement_node = None
    failover_client = None
    try:
        await pair["node1"].stop()
        await pair["server1"].stop()

        await wait_until(
            lambda: pair["node2"].role == "primary" and pair["node2"].term == 1
        )

        service_repl = IdentityService(
            db_path=str(tmp_path / "identity-1-replacement.db"), secret=SECRET
        )
        replacement_node = ReplicatedNode(
            "identity",
            1,
            0,
            _next_mirror_port(),
            ("127.0.0.1", pair["node2"].mirror_bound_port),
            mutate=service_repl.mutate,
            apply_transition=service_repl.apply_transition,
            snapshot=service_repl.snapshot,
            restore_snapshot=service_repl.restore_snapshot,
            term_path=str(tmp_path / "identity-1-replacement.term"),
            **TIMINGS,
        )
        await replacement_node.start()
        await wait_until(
            lambda: replacement_node.term == 1
            and pair["node2"]._peer_link is not None
            and pair["node2"]._peer_link.peer_index == 1
        )

        failover_client = IdentityClient(
            [pair["address1"], pair["address2"]],
            timeout_s=1.0,
        )
        result = await failover_client.register_agent("recovered")
        agent_id = result["agent_id"]

        renewed = await failover_client.heartbeat(agent_id, result["token"])
        assert renewed["token"] != result["token"]
        await failover_client.deactivate_agent(agent_id)

        for service in (service_repl, pair["service2"]):
            agent = service.store.get_agent(agent_id)
            assert agent is not None
            assert agent["status"] == STATUS_DEACTIVATED
    finally:
        if failover_client is not None:
            await failover_client.close()
        if replacement_node is not None:
            await replacement_node.stop()
        await close_pair(pair)


@pytest.mark.asyncio
async def test_heartbeat_served_by_any_replica(tmp_path):
    pair = await build_pair(tmp_path)
    try:
        registered = await pair["client"].call("register_agent", "echo")
        agent_id = registered["agent_id"]

        renewed = await pair["client"].call(
            "heartbeat", agent_id, registered["token"]
        )

        assert renewed["token"] != registered["token"]
        assert renewed["expires_at"] > time.time()
        claims = await pair["client"].call("verify_token", renewed["token"])
        assert claims["agent_id"] == agent_id
        assert claims["scopes"] == ["agent"]
    finally:
        await close_pair(pair)


@pytest.mark.asyncio
async def test_identity_persists_across_restart(tmp_path):
    pair = await build_pair(tmp_path)
    try:
        result = await pair["client"].call("register_agent", "persist")
        agent_id = result["agent_id"]
        db_path = pair["service1"].store.db_path
        name = "persist"
    finally:
        await close_pair(pair)

    restarted = IdentityService(db_path=db_path, secret=SECRET)
    agent = await restarted.get_agent(agent_id)
    assert agent["status"] == STATUS_ACTIVE
    assert agent["name"] == name


@pytest.mark.asyncio
async def test_mutation_error_propagates_without_demote(tmp_path):
    pair = await build_pair(tmp_path)
    try:
        with pytest.raises(PlatformError) as exc:
            await pair["client"].call("deactivate_agent", "agente-inexistente")
        assert exc.value.code == "NOT_FOUND"
        assert pair["node1"].role == "primary"
        assert pair["node2"].role == "standby"
    finally:
        await close_pair(pair)


@pytest.mark.asyncio
async def test_identity_client_methods_and_models(tmp_path):
    pair = await build_pair(tmp_path)
    # Arranca por el standby: register_agent debe conmutar al primario.
    client = IdentityClient([pair["address2"], pair["address1"]], timeout_s=1.0)
    try:
        registered = await client.register_agent("echo")
        agent_id = registered["agent_id"]

        claims = await client.verify_token(registered["token"])
        assert isinstance(claims, Claims)
        assert claims.agent_id == agent_id

        agent = await client.get_agent(agent_id)
        assert agent["name"] == "echo"
        assert agent["status"] == STATUS_ACTIVE
        assert agent_id in [row["agent_id"] for row in await client.list_agents()]

        renewed = await client.heartbeat(agent_id, registered["token"])
        assert renewed["token"] != registered["token"]
        health = await client.health()
        assert health["service"] == "identity"
        assert health["status"] == "healthy"
        assert health["role"] in ("primary", "standby")

        await client.deactivate_agent(agent_id)
        assert pair["service2"].store.get_agent(agent_id)["status"] == STATUS_DEACTIVATED
        with pytest.raises(PlatformError) as exc:
            await client.heartbeat(agent_id, registered["token"])
        assert exc.value.code == "AUTH_ERROR"
    finally:
        await client.close()
        await close_pair(pair)
