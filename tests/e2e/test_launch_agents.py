import asyncio

import pytest
import ray

from common.config import RAY_NAMESPACE
from common.errors import PlatformError
from common.models import DiscoverQuery
from runtime import launch_agents
from sdk.platform_client import PlatformClient


def make_client():
    client = PlatformClient()
    client.bus.RETRY_BACKOFFS_S = (0.01, 0.01, 0.01)
    return client


async def wait_for_matches(client, capability, timeout_s=4.0):
    """Discover con sondeo: el gossip tarda ~1-2 s en llegar a todos los nodos."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    matches = []
    while loop.time() < deadline:
        matches = await client.discover(DiscoverQuery(capability=capability))
        if matches:
            return matches
        await asyncio.sleep(0.2)
    return matches


@pytest.mark.asyncio
async def test_spawned_agent_serves_capability():
    handle = launch_agents.spawn_agent("echo", instance_id="t1")
    try:
        client = make_client()

        health = await handle.health.remote()
        assert health["instance_id"] == "t1"
        assert health["capabilities"] == ["echo.text"]

        assert await wait_for_matches(client, "echo.text"), "echo.text no visible en el registro"

        reply = await client.request("echo.text", {"text": "hola"}, timeout_s=3)
        assert reply["type"] == "response"
        assert reply["payload"] == {"text": "hola"}
    finally:
        launch_agents.kill_agent(handle, name=launch_agents.actor_name("echo", "t1"))


@pytest.mark.asyncio
async def test_kill_stops_serving_and_base_is_restorable():
    launch_agents.kill_service("agent-echo-base")
    handle = launch_agents.spawn_agent("echo", instance_id="t1")
    try:
        client = make_client()
        client.bus.max_retries = 0
        reply = await client.request("echo.text", {"text": "x"}, timeout_s=3)
        assert reply["type"] == "response"

        launch_agents.kill_agent(handle, name="agent-echo-t1")
        with pytest.raises(PlatformError) as exc:
            await client.request("echo.text", {"text": "x"}, timeout_s=0.5)
        assert exc.value.code == "REQUEST_FAILED"
    finally:
        launch_agents.spawn_agent("echo", instance_id="base")


@pytest.mark.asyncio
async def test_reject_agent_takes_over_math_add():
    client = make_client()
    launch_agents.kill_service("agent-math-base")
    reject_handle = launch_agents.spawn_agent("reject", instance_id="t1")
    try:
        reply = await client.request("math.add", {"a": 1, "b": 2}, timeout_s=2)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == "OVERLOADED"
        assert reply["payload"]["retryable"] is True
        assert reply["correlation_id"]
    finally:
        launch_agents.kill_agent(reject_handle, name="agent-reject-t1")
        launch_agents.spawn_agent("math", instance_id="base")


@pytest.mark.asyncio
async def test_failover_agent_dies_after_die_after():
    handle = launch_agents.spawn_agent("failover", instance_id="t1", die_after=2)
    client = make_client()

    reply = await client.request("math.mul", {"a": 3, "b": 4}, timeout_s=3)
    assert reply["type"] == "response"
    assert reply["payload"] == {"result": 12}

    await asyncio.sleep(3)
    with pytest.raises(ValueError):
        ray.get_actor("agent-failover-t1", namespace=RAY_NAMESPACE)