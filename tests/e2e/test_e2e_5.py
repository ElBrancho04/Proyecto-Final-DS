from contextlib import suppress

import pytest

from runtime import launch_agents
from sdk.platform_client import PlatformClient

REJECT_INSTANCE = "e5"


@pytest.mark.asyncio
async def test_reject_agent_takes_over_math_add():
    """F16: con MathAgent detenido, math.add responde OVERLOADED retryable con
    correlation_id incluso agotando los reintentos del bus."""
    client = PlatformClient()
    reject_name = launch_agents.actor_name("reject", REJECT_INSTANCE)

    with suppress(Exception):
        launch_agents.kill_service("agent-math-base")
    launch_agents.spawn_agent("reject", instance_id=REJECT_INSTANCE)
    try:
        reply = await client.request("math.add", {"a": 1, "b": 2}, timeout_s=5)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == "OVERLOADED"
        assert reply["payload"]["retryable"] is True
        assert reply["correlation_id"]
    finally:
        with suppress(Exception):
            launch_agents.kill_service(reject_name)
        launch_agents.spawn_agent("math", instance_id="base")

    # La restauración devuelve math.add a respuestas normales
    reply = await client.request("math.add", {"a": 3, "b": 4}, timeout_s=5)
    assert reply["type"] == "response"
    assert reply["payload"] == {"result": 7}