import asyncio
import json

import pytest

from common.errors import PlatformError, Reject
from common.messages import RejectCode
from common.models import DiscoverQuery
from agents.echo import EchoAgent
from sdk.messaging import MessageBus
from tests.fakes import FakeIdentity, FakeRegistry, InMemoryAsyncBroker


class RejectingEcho(EchoAgent):
    async def handle(self, capability_id, payload, envelope):
        raise Reject(RejectCode.OVERLOADED.value, "busy", retryable=True)


class SlowEcho(EchoAgent):
    async def handle(self, capability_id, payload, envelope):
        await asyncio.sleep(0.5)
        return {"text": payload.get("text")}


class NoPublishRegistry(FakeRegistry):
    async def publish(self, token, agent_id, capability, instance_id):
        raise PlatformError("REGISTRY_UNAVAILABLE", "registro caído")


def make_agent(tmp_path, *, agent_cls=EchoAgent, cycle_s=3600.0, **kwargs):
    kwargs.setdefault("identity", FakeIdentity())
    kwargs.setdefault("registry", FakeRegistry())
    kwargs.setdefault("broker", InMemoryAsyncBroker())
    return agent_cls(
        cycle_s=cycle_s,
        identity_file=str(tmp_path / "echo.json"),
        **kwargs,
    )


def make_caller(broker):
    caller = MessageBus("caller", broker)
    caller.POLL_INTERVAL_S = 0.01
    return caller


def speed_up(agent):
    agent._bus.POLL_INTERVAL_S = 0.01


@pytest.mark.asyncio
async def test_first_start_creates_identity_and_publishes(tmp_path):
    agent = make_agent(tmp_path)
    await agent.start()
    try:
        identity = agent._identity
        assert identity.register_calls == ["agent-0001"]
        assert agent.agent_id == "agent-0001"

        with open(agent.identity_file, encoding="utf-8") as f:
            stored = json.load(f)
        assert stored["agent_id"] == "agent-0001"
        assert stored["token"] == "token-agent-0001"

        assert agent._registry.publish_calls == [("agent-0001", "echo.text")]
        matches = await agent._registry.discover(DiscoverQuery(capability="echo.text"))
        assert [m.instance_id for m in matches] == [agent.instance_id]
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_echo_roundtrip_via_bus(tmp_path):
    broker = InMemoryAsyncBroker()
    agent = make_agent(tmp_path, broker=broker)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(broker).send_request("echo.text", {"text": "hola"}, timeout_s=2)
        assert reply["type"] == "response"
        assert reply["from_agent_id"] == agent.agent_id
        assert reply["payload"] == {"text": "hola"}
        assert reply["correlation_id"]
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_restart_preserves_agent_id(tmp_path):
    agent1 = make_agent(tmp_path)
    await agent1.start()
    first_id = agent1.agent_id
    await agent1.stop()

    # Nueva instancia del mismo tipo: carga la identidad del archivo y re-publica
    # bajo el mismo agent_id, sin registrar de nuevo.
    agent2 = make_agent(
        tmp_path,
        identity=agent1._identity,
        registry=agent1._registry,
        broker=agent1._broker,
    )
    await agent2.start()
    try:
        assert agent2.agent_id == first_id
        assert agent2._identity.register_calls == [first_id]

        with open(agent2.identity_file, encoding="utf-8") as f:
            assert json.load(f)["agent_id"] == first_id

        matches = await agent2._registry.discover(DiscoverQuery(capability="echo.text"))
        assert [m.agent_id for m in matches] == [first_id]
    finally:
        await agent2.stop()


@pytest.mark.asyncio
async def test_renew_not_found_republishes(tmp_path):
    registry = FakeRegistry()
    registry.fail_next_renew_with(PlatformError("NOT_FOUND", "sin entradas vivas"))
    agent = make_agent(tmp_path, registry=registry, cycle_s=0.05)
    await agent.start()
    try:
        await asyncio.sleep(0.3)

        # El primer renew falló una vez y se re-publicó; los siguientes renovan.
        assert registry.publish_calls == [
            ("agent-0001", "echo.text"),
            ("agent-0001", "echo.text"),
        ]
        matches = await registry.discover(DiscoverQuery(capability="echo.text"))
        assert [m.agent_id for m in matches] == ["agent-0001"]
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_heartbeat_auth_error_reregisters(tmp_path):
    identity = FakeIdentity()
    identity.fail_next_heartbeat_with(PlatformError("AUTH_ERROR", "token expirado"))
    registry = FakeRegistry()
    agent = make_agent(tmp_path, identity=identity, registry=registry, cycle_s=0.05)
    await agent.start()
    try:
        await asyncio.sleep(0.3)

        # Único camino de re-registro: identidad nueva, archivo actualizado,
        # capacidades re-publicadas bajo el nuevo agent_id.
        assert identity.register_calls == ["agent-0001", "agent-0002"]
        assert agent.agent_id == "agent-0002"

        with open(agent.identity_file, encoding="utf-8") as f:
            assert json.load(f)["agent_id"] == "agent-0002"

        assert registry.publish_calls == [
            ("agent-0001", "echo.text"),
            ("agent-0002", "echo.text"),
        ]
        assert any(agent_id == "agent-0002" for agent_id, _ in identity.heartbeat_calls)
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_cycle_heartbeats_and_reports_load(tmp_path):
    broker = InMemoryAsyncBroker()
    identity = FakeIdentity()
    registry = FakeRegistry()
    agent = make_agent(tmp_path, agent_cls=SlowEcho, broker=broker, identity=identity, registry=registry, cycle_s=0.05)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(broker).send_request("echo.text", {"text": "x"}, timeout_s=3)
        assert reply["type"] == "response"

        # Mientras el handler de 0.5 s estaba en vuelo, el ciclo reportó carga > 0
        assert len(identity.heartbeat_calls) >= 2
        assert any(load > 0 for _, load in registry.renew_calls)
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_publish_failure_at_start_keeps_agent_serving(tmp_path):
    broker = InMemoryAsyncBroker()
    agent = make_agent(tmp_path, registry=NoPublishRegistry(), broker=broker)
    await agent.start()
    speed_up(agent)
    try:
        # Arrancar no depende del registro; el serving sigue operativo
        reply = await make_caller(broker).send_request("echo.text", {"text": "hola"}, timeout_s=2)
        assert reply["type"] == "response"
        assert agent._registry.publish_calls == []
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_stop_withdraws_and_stops_serving(tmp_path):
    broker = InMemoryAsyncBroker()
    registry = FakeRegistry()
    agent = make_agent(tmp_path, broker=broker, registry=registry)
    await agent.start()
    speed_up(agent)
    caller = make_caller(broker)

    reply = await caller.send_request("echo.text", {"text": "hola"}, timeout_s=2)
    assert reply["type"] == "response"

    await agent.stop()

    assert ("agent-0001", "echo.text") not in registry.entries
    with pytest.raises(PlatformError) as exc:
        await caller.send_request("echo.text", {"text": "hola"}, timeout_s=0.3, max_retries=0)
    assert exc.value.code == "REQUEST_FAILED"


@pytest.mark.asyncio
async def test_health_reports_identity_and_capabilities(tmp_path):
    agent = make_agent(tmp_path)
    await agent.start()
    try:
        health = await agent.health()
        assert health["agent_id"] == "agent-0001"
        assert health["capabilities"] == ["echo.text"]
        assert health["in_flight"] == 0
        assert health["instance_id"]
    finally:
        await agent.stop()


def test_instance_id_is_unique_per_instance(tmp_path):
    file = str(tmp_path / "echo.json")
    first = EchoAgent(identity_file=file)
    second = EchoAgent(identity_file=file)
    assert first.instance_id != second.instance_id


@pytest.mark.asyncio
async def test_reject_returns_reject_envelope(tmp_path):
    broker = InMemoryAsyncBroker()
    agent = make_agent(tmp_path, agent_cls=RejectingEcho, broker=broker)
    await agent.start()
    speed_up(agent)
    try:
        caller = make_caller(broker)
        caller.RETRY_BACKOFFS_S = (0.01, 0.01, 0.01)
        reply = await caller.send_request("echo.text", {"text": "hola"}, timeout_s=2)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == "OVERLOADED"
        assert reply["payload"]["retryable"] is True
        assert reply["correlation_id"]
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_corrupt_identity_file_starts_fresh(tmp_path):
    identity_file = tmp_path / "echo.json"
    identity_file.write_text("{{{no-es-json")

    agent = make_agent(tmp_path)
    await agent.start()
    try:
        assert agent._identity.register_calls == ["agent-0001"]
        with open(agent.identity_file, encoding="utf-8") as f:
            assert json.load(f)["agent_id"] == "agent-0001"
    finally:
        await agent.stop()