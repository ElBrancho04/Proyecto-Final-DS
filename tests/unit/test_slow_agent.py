import asyncio

import pytest

from agents.slow_agent import SlowAgent
from common.messages import RejectCode
from sdk.messaging import MessageBus
from tests.fakes import FakeIdentity, FakeRegistry, InMemoryAsyncBroker


def make_agent(tmp_path, max_concurrency=10):
    return SlowAgent(
        max_concurrency=max_concurrency,
        identity=FakeIdentity(),
        registry=FakeRegistry(),
        broker=InMemoryAsyncBroker(),
        identity_file=str(tmp_path / "slow.json"),
    )


def make_caller(broker):
    caller = MessageBus("caller", broker)
    caller.POLL_INTERVAL_S = 0.01
    return caller


def speed_up(agent):
    agent._bus.POLL_INTERVAL_S = 0.01


@pytest.mark.asyncio
async def test_sleep_roundtrip(tmp_path):
    agent = make_agent(tmp_path)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request("io.sleep", {"seconds": 0.2}, timeout_s=2)
        assert reply["type"] == "response"
        assert reply["payload"] == {"slept": 0.2}
    finally:
        await agent.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{"seconds": "x"}, {"seconds": True}, {}, {"seconds": -1}, {"seconds": 31}])
async def test_invalid_input_rejects(tmp_path, payload):
    agent = make_agent(tmp_path)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request("io.sleep", payload, timeout_s=2)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == RejectCode.VALIDATION_ERROR.value
        assert reply["payload"]["retryable"] is False
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_overloaded_when_concurrency_exhausted(tmp_path):
    agent = make_agent(tmp_path, max_concurrency=1)
    await agent.start()
    speed_up(agent)
    caller = make_caller(agent._broker)
    try:
        first = asyncio.create_task(caller.send_request("io.sleep", {"seconds": 0.4}, timeout_s=3))
        await asyncio.sleep(0.15)  # el primer request ya está en vuelo

        reply = await caller.send_request("io.sleep", {"seconds": 0.1}, timeout_s=2, max_retries=0)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == RejectCode.OVERLOADED.value
        assert reply["payload"]["retryable"] is True

        result = await first
        assert result["payload"] == {"slept": 0.4}
    finally:
        await agent.stop()