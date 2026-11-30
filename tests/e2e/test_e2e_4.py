import pytest

from runtime import launch_agents
from sdk.platform_client import PlatformClient


@pytest.mark.asyncio
async def test_request_response_roundtrip():
    """F0: request/response real contra el echo base, con correlation_id trazable."""
    handle = launch_agents.spawn_agent("echo", instance_id="base")
    agent_id = (await handle.health.remote())["agent_id"]

    client = PlatformClient()
    reply = await client.request("echo.text", {"text": "hola e2e"}, timeout_s=5)

    assert reply["type"] == "response"
    assert reply["payload"] == {"text": "hola e2e"}
    assert reply["correlation_id"]
    assert reply["from_agent_id"] == agent_id