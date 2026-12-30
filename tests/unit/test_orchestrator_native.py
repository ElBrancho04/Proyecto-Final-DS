"""Tests del orquestador nativo: store replicado, RPC, promoción y reincorporación."""
import asyncio
import itertools
from typing import Any, Awaitable, Callable, Dict, Optional

import pytest

from common.errors import PlatformError
from common.models import CapabilitySpec
from common.replication import ReplicatedNode
from common.transport import RpcClient
from orchestrator.client import NativeOrchestratorClient
from orchestrator.server import OrchestratorServer
from orchestrator.service import OrchestratorService
from orchestrator.store import OrchestratorStore
from orchestrator.task_store import ReplicatedTaskStore
from sdk.messaging import MessageBus
from tests.fakes import FakeRegistry, InMemoryAsyncBroker

TIMINGS = {
    "heartbeat_s": 0.05,
    "dead_after_s": 0.15,
    "promote_after_s": 0.2,
    "mirror_timeout_s": 0.2,
    "dial_retry_s": 0.05,
}

_mirror_ports = itertools.count(7900)


def _next_mirror_port() -> int:
    return next(_mirror_ports)


async def wait_until(predicate, timeout_s: float = 3.0, interval: float = 0.02) -> None:
    """Sondea una condición hasta que se cumpla o venza el plazo."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condición no alcanzada antes del timeout")
        await asyncio.sleep(interval)


def task_or_none(store: OrchestratorStore, task_id: str) -> Optional[Dict[str, Any]]:
    try:
        return store.get_task(task_id)
    except PlatformError as exc:
        if exc.code == "NOT_FOUND":
            return None
        raise


async def register_capability(
    registry: FakeRegistry,
    capability_id: str = "work.step",
    agent_id: str = "agent-test",
) -> None:
    await registry.publish(
        token="test-token",
        agent_id=agent_id,
        capability=CapabilitySpec(capability_id=capability_id, name=capability_id),
        instance_id=f"{agent_id}-inst",
    )


def make_agent_bus(broker, handler, capability_id: str = "work.step"):
    bus = MessageBus("agent-test", broker)
    bus.POLL_INTERVAL_S = 0.01
    return asyncio.create_task(bus.serve(capability_id, handler, max_concurrency=5))


async def stop_task(task) -> None:
    if task is None:
        return
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def build_pair(
    tmp_path,
    step_timeout_s: float = 2.0,
    tick_s: float = 0.02,
    *,
    registry: Optional[FakeRegistry] = None,
    broker: Optional[InMemoryAsyncBroker] = None,
):
    store1 = OrchestratorStore(db_path=str(tmp_path / "orchestrator-1.db"))
    store2 = OrchestratorStore(db_path=str(tmp_path / "orchestrator-2.db"))
    mirror1 = _next_mirror_port()
    mirror2 = _next_mirror_port()

    node1 = ReplicatedNode(
        "orchestrator",
        1,
        0,
        mirror1,
        ("127.0.0.1", mirror2),
        mutate=store1.mutate,
        apply_transition=store1.apply_transition,
        snapshot=store1.snapshot,
        restore_snapshot=store1.restore_snapshot,
        term_path=str(tmp_path / "orchestrator-1.term"),
        **TIMINGS,
    )
    node2 = ReplicatedNode(
        "orchestrator",
        2,
        0,
        mirror2,
        ("127.0.0.1", mirror1),
        mutate=store2.mutate,
        apply_transition=store2.apply_transition,
        snapshot=store2.snapshot,
        restore_snapshot=store2.restore_snapshot,
        term_path=str(tmp_path / "orchestrator-2.term"),
        **TIMINGS,
    )

    registry = registry if registry is not None else FakeRegistry()
    broker = broker if broker is not None else InMemoryAsyncBroker()
    await register_capability(registry)

    service1 = OrchestratorService(
        store=ReplicatedTaskStore(store1, node1),
        registry=registry,
        broker=broker,
        step_timeout_s=step_timeout_s,
    )
    service2 = OrchestratorService(
        store=ReplicatedTaskStore(store2, node2),
        registry=registry,
        broker=broker,
        step_timeout_s=step_timeout_s,
    )
    service1.default_executor.bus.POLL_INTERVAL_S = 0.01
    service2.default_executor.bus.POLL_INTERVAL_S = 0.01

    server1 = OrchestratorServer(
        service1,
        node1,
        host="127.0.0.1",
        port=0,
        tick_s=tick_s,
        role_poll_s=0.02,
    )
    server2 = OrchestratorServer(
        service2,
        node2,
        host="127.0.0.1",
        port=0,
        tick_s=tick_s,
        role_poll_s=0.02,
    )
    clients = []
    try:
        await server1.start()
        await server2.start()
        await wait_until(
            lambda: node1.role == "primary"
            and node2.role == "standby"
            and node1._peer_link is not None
            and server1._tick_task is not None
            and not server1._tick_task.done()
        )
        # Deja que el primer tick (sin tareas) termine y quede dormido.
        await asyncio.sleep(0)
        address1 = ("127.0.0.1", server1.port)
        address2 = ("127.0.0.1", server2.port)
        client = NativeOrchestratorClient([address1, address2], timeout_s=2.0)
        clients.append(client)
    except BaseException:
        for client in clients:
            await client.close()
        await server1.stop()
        await server2.stop()
        await node1.stop()
        await node2.stop()
        raise
    return (server1, server2), (node1, node2), (store1, store2), client


async def close_pair(servers, nodes, client) -> None:
    await client.close()
    for server in reversed(servers):
        await server.stop()
    for node in reversed(nodes):
        await node.stop()


async def start_replacement(
    tmp_path,
    promoted_node: ReplicatedNode,
    *,
    tick_s: float = 60.0,
):
    store = OrchestratorStore(
        db_path=str(tmp_path / "orchestrator-1-replacement.db")
    )
    mirror = _next_mirror_port()
    node = ReplicatedNode(
        "orchestrator",
        1,
        0,
        mirror,
        ("127.0.0.1", promoted_node.mirror_bound_port),
        mutate=store.mutate,
        apply_transition=store.apply_transition,
        snapshot=store.snapshot,
        restore_snapshot=store.restore_snapshot,
        term_path=str(tmp_path / "orchestrator-1-replacement.term"),
        **TIMINGS,
    )
    service = OrchestratorService(
        store=ReplicatedTaskStore(store, node),
        registry=FakeRegistry(),
        broker=InMemoryAsyncBroker(),
        step_timeout_s=10.0,
    )
    service.default_executor.bus.POLL_INTERVAL_S = 0.01
    server = OrchestratorServer(
        service,
        node,
        host="127.0.0.1",
        port=0,
        tick_s=tick_s,
        role_poll_s=0.02,
    )
    await server.start()
    return server, node, store


# ---------------------------------------------------------------------------
# Mutaciones y transiciones del store
# ---------------------------------------------------------------------------


def test_mutate_create_returns_task_and_put_task_transition(tmp_path):
    store = OrchestratorStore(db_path=str(tmp_path / "store.db"))

    task, transition = store.mutate(
        "create_task",
        [[{"capability_id": "echo.say"}], {"text": "hola"}, "flow-1", None],
    )

    assert transition["op"] == "put_task"
    rows = transition["rows"]
    assert rows["task"]["task_id"] == task["task_id"]
    assert len(rows["steps"]) == 1
    assert [event["type"] for event in rows["events"]] == ["TASK_CREATED"]
    assert store.get_task(task["task_id"]) == task


def test_mutate_update_step_transitions_and_exports_rows(tmp_path):
    store = OrchestratorStore(db_path=str(tmp_path / "store.db"))
    task, _ = store.mutate(
        "create_task",
        [[{"capability_id": "work.step"}], {"seconds": 0.1}, None, None],
    )
    task_id = task["task_id"]
    step_id = task["steps"][0]["step_id"]

    updated, transition = store.mutate(
        "update_step",
        [
            step_id,
            {
                "state": "RUNNING",
                "attempt": 1,
                "event_task_id": task_id,
                "event_type": "STEP_STARTED",
                "event_payload": {"step_id": step_id, "attempt": 1},
            },
        ],
    )

    assert updated["steps"][0]["state"] == "RUNNING"
    assert updated["steps"][0]["attempt"] == 1
    assert transition["op"] == "put_task"
    rows = transition["rows"]
    assert rows["task"]["task_id"] == task_id
    assert rows["steps"][0]["state"] == "RUNNING"
    assert rows["steps"][0]["attempt"] == 1
    assert [event["type"] for event in rows["events"]] == [
        "TASK_CREATED",
        "STEP_STARTED",
    ]
    assert store.get_task(task_id) == updated


def test_apply_transition_put_task_is_idempotent(tmp_path):
    primary = OrchestratorStore(db_path=str(tmp_path / "primary.db"))
    standby = OrchestratorStore(db_path=str(tmp_path / "standby.db"))
    task, transition = primary.mutate(
        "create_task",
        [[{"capability_id": "work.step"}], {"n": 1}, None, None],
    )
    task_id = task["task_id"]
    step_id = task["steps"][0]["step_id"]
    _, transition = primary.mutate(
        "update_step",
        [
            step_id,
            {
                "state": "RUNNING",
                "attempt": 1,
                "event_task_id": task_id,
                "event_type": "STEP_STARTED",
                "event_payload": {"step_id": step_id, "attempt": 1},
            },
        ],
    )

    standby.apply_transition(transition)
    first = standby.get_task(task_id)
    standby.apply_transition(transition)
    second = standby.get_task(task_id)

    assert second == first
    assert [event["type"] for event in second["task_events"]] == [
        "TASK_CREATED",
        "STEP_STARTED",
    ]


def test_mutate_unknown_method_raises(tmp_path):
    store = OrchestratorStore(db_path=str(tmp_path / "store.db"))
    with pytest.raises(PlatformError) as exc:
        store.mutate("desconocida", [])
    assert exc.value.code == "INVALID_PAYLOAD"


def test_apply_transition_unknown_op_raises(tmp_path):
    store = OrchestratorStore(db_path=str(tmp_path / "store.db"))
    with pytest.raises(PlatformError) as exc:
        store.apply_transition({"op": "desconocida"})
    assert exc.value.code == "INVALID_PAYLOAD"


# ---------------------------------------------------------------------------
# Par replicado y RPC
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_task_replicates_to_standby(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    try:
        task_id = await client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={"n": 1},
            flow_id="flow-create",
        )

        standby_task = stores[1].get_task(task_id)
        primary_task = stores[0].get_task(task_id)
        assert standby_task == primary_task
        assert standby_task["state"] == "CREATED"
        assert len(standby_task["steps"]) == 1
        assert [e["type"] for e in standby_task["task_events"]] == ["TASK_CREATED"]
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_mutations_on_standby_failover_to_primary(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    address1 = ("127.0.0.1", servers[0].port)
    address2 = ("127.0.0.1", servers[1].port)
    direct = RpcClient(address2, timeout_s=1.0)
    failover_client = None
    try:
        with pytest.raises(PlatformError) as exc:
            await direct.call(
                "create_task",
                [{"capability_id": "work.step"}],
                None,
                {"n": 2},
                None,
            )
        assert exc.value.code == "UNAVAILABLE"

        failover_client = NativeOrchestratorClient(
            [address2, address1], timeout_s=2.0
        )
        task_id = await failover_client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={"n": 2},
        )
        assert stores[0].get_task(task_id)["state"] == "CREATED"
        assert stores[1].get_task(task_id) == stores[0].get_task(task_id)
    finally:
        if failover_client is not None:
            await failover_client.close()
        await direct.close()
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_full_task_completes_and_replicates(tmp_path):
    registry = FakeRegistry()
    broker = InMemoryAsyncBroker()
    servers, nodes, stores, client = await build_pair(
        tmp_path,
        step_timeout_s=5.0,
        tick_s=0.02,
        registry=registry,
        broker=broker,
    )
    agent_task = None
    try:
        async def handler(capability_id, payload, envelope):
            return {"n": payload["n"] + 1}

        agent_task = make_agent_bus(broker, handler)
        task_id = await client.create_task(
            steps=[
                {"capability_id": "work.step"},
                {"capability_id": "work.step"},
            ],
            input_data={"n": 1},
        )

        final_task = await client.wait_task(
            task_id, timeout_s=5.0, poll_interval_s=0.05
        )

        assert final_task["state"] == "COMPLETED"
        assert final_task["output"] == {"n": 3}
        assert [step["state"] for step in final_task["steps"]] == ["DONE", "DONE"]
        assert stores[1].get_task(task_id) == final_task
    finally:
        await stop_task(agent_task)
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_cancel_task_replicates(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    try:
        task_id = await client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={"n": 1},
        )

        await client.cancel_task(task_id)

        primary_task = stores[0].get_task(task_id)
        standby_task = stores[1].get_task(task_id)
        assert primary_task["state"] == "CANCELLED"
        assert standby_task == primary_task
        assert [e["type"] for e in standby_task["task_events"]].count(
            "TASK_CANCELLED"
        ) == 1
    finally:
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_health_reports_role_term_pid(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    address1 = ("127.0.0.1", servers[0].port)
    direct = RpcClient(address1, timeout_s=1.0)
    try:
        await client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={},
        )
        health = await direct.call("health")

        assert health["role"] == "primary"
        assert isinstance(health["term"], int)
        assert health["pid"] > 0
        assert health["tasks_count"] == 1
    finally:
        await direct.close()
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_get_task_not_found_propagates(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    address2 = ("127.0.0.1", servers[1].port)
    failover_client = NativeOrchestratorClient(
        [address2, ("127.0.0.1", 1)], timeout_s=1.0
    )
    try:
        with pytest.raises(PlatformError) as exc:
            await failover_client.get_task("no-existe")
        assert exc.value.code == "NOT_FOUND"
        assert exc.value.code != "REQUEST_FAILED"
    finally:
        await failover_client.close()
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_wait_task_timeout_reports_last_state(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    try:
        task_id = await client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={},
        )
        with pytest.raises(PlatformError) as exc:
            await client.wait_task(task_id, timeout_s=0.05, poll_interval_s=0.01)
        assert exc.value.code == "REQUEST_TIMEOUT"
        assert "CREATED" in exc.value.details
    finally:
        await close_pair(servers, nodes, client)


# ---------------------------------------------------------------------------
# Promoción a mitad de un paso y reincorporación por snapshot
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_promotion_resumes_running_task(tmp_path):
    registry = FakeRegistry()
    broker = InMemoryAsyncBroker()
    servers, nodes, stores, client = await build_pair(
        tmp_path,
        step_timeout_s=10.0,
        tick_s=0.02,
        registry=registry,
        broker=broker,
    )
    replacement_server = None
    replacement_node = None
    replacement_store = None
    replacement_client = None
    agent_task = None
    try:
        async def handler(capability_id, payload, envelope):
            await asyncio.sleep(payload["seconds"])
            return {"slept": payload["seconds"], "step_id": envelope.get("step_id")}

        agent_task = make_agent_bus(broker, handler)
        task_id = await client.create_task(
            steps=[
                {"capability_id": "work.step", "input": {"seconds": 0.05}},
                {"capability_id": "work.step", "input": {"seconds": 2.0}},
            ]
        )

        def step2_running_in_standby() -> bool:
            task = task_or_none(stores[1], task_id)
            if task is None:
                return False
            return (
                task["steps"][0]["state"] == "DONE"
                and task["steps"][1]["state"] == "RUNNING"
            )

        await wait_until(step2_running_in_standby, timeout_s=5.0)
        standby_task = stores[1].get_task(task_id)
        step2_id = standby_task["steps"][1]["step_id"]
        idem_key = standby_task["steps"][1]["idempotency_key"]

        await servers[0].stop()
        await nodes[0].stop()
        await wait_until(
            lambda: nodes[1].role == "primary" and nodes[1].term == 1,
            timeout_s=5.0,
        )

        replacement_server, replacement_node, replacement_store = (
            await start_replacement(tmp_path, nodes[1])
        )
        await wait_until(
            lambda: replacement_node.role == "standby"
            and replacement_node.term == 1
            and nodes[1]._peer_link is not None
            and task_or_none(replacement_store, task_id) is not None,
            timeout_s=5.0,
        )

        address2 = ("127.0.0.1", servers[1].port)
        replacement_client = NativeOrchestratorClient(
            [address2], timeout_s=2.0
        )
        final_task = await replacement_client.wait_task(
            task_id, timeout_s=15.0, poll_interval_s=0.05
        )

        assert final_task["state"] == "COMPLETED"
        assert final_task["steps"][1]["attempt"] == 2
        assert final_task["steps"][1]["idempotency_key"] == idem_key
        assert final_task["output"] == {"slept": 2.0, "step_id": step2_id}

        step2_events = [
            event
            for event in final_task["task_events"]
            if event["payload"].get("step_id") == step2_id
        ]
        assert [event["type"] for event in step2_events] == [
            "STEP_STARTED",
            "STEP_REASSIGNED",
            "STEP_REASSIGNED",
            "STEP_DONE",
        ]
        assert step2_events[1]["payload"]["reason"] == "recovery"
        assert step2_events[1]["payload"]["attempt"] == 1
        assert step2_events[2]["payload"]["attempt"] == 2

        assert replacement_store.get_task(task_id) == final_task
        rows = replacement_store.export_task_rows(task_id)
        before_replay = replacement_store.get_task(task_id)
        replacement_store.apply_transition({"op": "put_task", "rows": rows})
        replacement_store.apply_transition({"op": "put_task", "rows": rows})
        assert replacement_store.get_task(task_id) == before_replay
    finally:
        if replacement_client is not None:
            await replacement_client.close()
        if replacement_server is not None:
            await replacement_server.stop()
        if replacement_node is not None:
            await replacement_node.stop()
        await stop_task(agent_task)
        await close_pair(servers, nodes, client)


@pytest.mark.asyncio
async def test_replacement_rejoins_via_snapshot(tmp_path):
    servers, nodes, stores, client = await build_pair(tmp_path, tick_s=1000.0)
    replacement_server = None
    replacement_node = None
    replacement_store = None
    failover_client = None
    try:
        old_task_id = await client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={"n": 1},
        )
        await client.cancel_task(old_task_id)

        await servers[0].stop()
        await nodes[0].stop()
        await wait_until(
            lambda: nodes[1].role == "primary" and nodes[1].term == 1,
            timeout_s=5.0,
        )

        replacement_server, replacement_node, replacement_store = (
            await start_replacement(tmp_path, nodes[1])
        )
        await wait_until(
            lambda: replacement_node.role == "standby"
            and replacement_node.term == 1
            and task_or_none(replacement_store, old_task_id) is not None,
            timeout_s=5.0,
        )
        assert replacement_store.get_task(old_task_id) == stores[1].get_task(
            old_task_id
        )

        address_replacement = ("127.0.0.1", replacement_server.port)
        address_promoted = ("127.0.0.1", servers[1].port)
        failover_client = NativeOrchestratorClient(
            [address_replacement, address_promoted], timeout_s=2.0
        )
        new_task_id = await failover_client.create_task(
            steps=[{"capability_id": "work.step"}],
            input_data={"n": 2},
        )

        assert stores[1].get_task(new_task_id)["state"] == "CREATED"
        assert replacement_store.get_task(new_task_id) == stores[1].get_task(
            new_task_id
        )
    finally:
        if failover_client is not None:
            await failover_client.close()
        if replacement_server is not None:
            await replacement_server.stop()
        if replacement_node is not None:
            await replacement_node.stop()
        await close_pair(servers, nodes, client)
