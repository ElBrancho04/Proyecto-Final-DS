import asyncio

import pytest

from common.models import CapabilitySpec, DiscoverQuery
from sdk.platform_client import PlatformClient

NODES = ("registry1", "registry2", "registry3")
CAPABILITY = "e2e.filter"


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
async def test_discover_filters_by_version_and_tags():
    client = PlatformClient()
    registered = await client.register_agent(name="e2e3")
    agent_id, token = registered["agent_id"], registered["token"]

    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(
            capability_id=CAPABILITY, name="E2E filter", version="2.0.0", tags=["alpha", "beta"]
        ),
        "inst-e2e3",
    )
    # La convergencia previa hace deterministas los filtros: discover rota entre nodos
    await wait_entry_everywhere(client, agent_id, CAPABILITY)

    def ours(matches):
        found = [m for m in matches if m.agent_id == agent_id]
        assert found, f"Sin match para {agent_id} en {[m.agent_id for m in matches]}"
        return found[0]

    match = ours(await client.discover(DiscoverQuery(capability=CAPABILITY)))
    assert match.version == "2.0.0"
    assert match.instance_id == "inst-e2e3"

    assert ours(await client.discover(DiscoverQuery(capability=CAPABILITY, version="2.0.0")))
    assert await client.discover(DiscoverQuery(capability=CAPABILITY, version="1.0.0")) == []

    assert ours(await client.discover(DiscoverQuery(capability=CAPABILITY, tags=["alpha"])))
    assert ours(await client.discover(DiscoverQuery(capability=CAPABILITY, tags=["alpha", "beta"])))
    assert await client.discover(DiscoverQuery(capability=CAPABILITY, tags=["alpha", "gamma"])) == []
    assert await client.discover(DiscoverQuery(capability=CAPABILITY, tags=["gamma"])) == []