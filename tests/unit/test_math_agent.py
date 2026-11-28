import pytest

from agents.math_agent import MathAgent
from common.messages import RejectCode
from sdk.messaging import MessageBus
from tests.fakes import FakeIdentity, FakeRegistry, InMemoryAsyncBroker


def make_agent(tmp_path):
    return MathAgent(
        identity=FakeIdentity(),
        registry=FakeRegistry(),
        broker=InMemoryAsyncBroker(),
        identity_file=str(tmp_path / "math.json"),
    )


def make_caller(broker):
    caller = MessageBus("caller", broker)
    caller.POLL_INTERVAL_S = 0.01
    return caller


def speed_up(agent):
    agent._bus.POLL_INTERVAL_S = 0.01


@pytest.mark.asyncio
async def test_math_add_roundtrip(tmp_path):
    agent = make_agent(tmp_path)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request("math.add", {"a": 2, "b": 3}, timeout_s=2)
        assert reply["type"] == "response"
        assert reply["payload"] == {"result": 5}
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_math_sub_roundtrip(tmp_path):
    agent = make_agent(tmp_path)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request("math.sub", {"a": 7, "b": 4}, timeout_s=2)
        assert reply["type"] == "response"
        assert reply["payload"] == {"result": 3}
    finally:
        await agent.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{"a": "x", "b": 2}, {"a": 1}, {"a": True, "b": 1}])
async def test_invalid_input_rejects_without_retries(tmp_path, payload):
    agent = make_agent(tmp_path)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request("math.add", payload, timeout_s=2)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == RejectCode.VALIDATION_ERROR.value
        assert reply["payload"]["retryable"] is False
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_health_lists_both_capabilities(tmp_path):
    agent = make_agent(tmp_path)
    await agent.start()
    try:
        health = await agent.health()
        assert health["capabilities"] == ["math.add", "math.sub"]
    finally:
        await agent.stop()