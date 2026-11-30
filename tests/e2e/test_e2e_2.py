import asyncio

import pytest

from common.models import CapabilitySpec
from sdk.platform_client import PlatformClient

NODES = ("registry1", "registry2", "registry3")


async def wait_entry_everywhere(client, agent_id, capability_id, timeout_s=8.0):
    """Sondea hasta que la entrada converge en los tres nodos por gossip."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    key = f"{agent_id}:{capability_id}"
    while loop.time() < deadline:
        states = [await client.get_registry_state(node) for node in NODES]
        if all(key in state for state in states):
            return states
        await asyncio.sleep(0.25)
    raise AssertionError(f"La entrada '{key}' no convergió en los tres nodos")


@pytest.mark.asyncio
async def test_publication_reaches_all_registry_nodes():
    client = PlatformClient()
    registered = await client.register_agent(name="e2e2")
    agent_id, token = registered["agent_id"], registered["token"]

    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(capability_id="e2e.gossip", name="E2E gossip", tags=["e2e"]),
        "inst-e2e2",
    )

    states = await wait_entry_everywhere(client, agent_id, "e2e.gossip")
    key = f"{agent_id}:e2e.gossip"
    origins = {state[key]["origin_node"] for state in states}
    assert len(origins) == 1  # la procedencia sobrevive el gossip intacta