import pytest

from common.models import CapabilitySpec, DiscoverQuery
from sdk.platform_client import PlatformClient
from tests.fakes import FakeBroker, FakeIdentity, FakeRegistry


def make_client(identity=None, registry=None):
    return PlatformClient(
        identity=identity if identity is not None else FakeIdentity(),
        registry=registry if registry is not None else FakeRegistry(),
        broker=FakeBroker(),
    )


@pytest.mark.asyncio
async def test_register_agent_returns_identity():
    identity = FakeIdentity()
    client = make_client(identity=identity)

    result = await client.register_agent(name="probe")

    assert result["agent_id"] == "agent-0001"
    assert result["token"] == "token-agent-0001"
    assert result["expires_at"] > 0
    assert identity.register_calls == ["agent-0001"]


@pytest.mark.asyncio
async def test_discover_returns_matches():
    registry = FakeRegistry()
    client = make_client(registry=registry)
    await registry.publish(
        "token", "agent-1", CapabilitySpec(capability_id="math.add", name="math.add"), "inst-1"
    )

    matches = await client.discover(DiscoverQuery(capability="math.add"))

    assert [m.agent_id for m in matches] == ["agent-1"]
    assert matches[0].instance_id == "inst-1"


@pytest.mark.asyncio
async def test_get_registry_state_exposes_entries():
    registry = FakeRegistry()
    client = make_client(registry=registry)
    await registry.publish(
        "token", "agent-1", CapabilitySpec(capability_id="math.add", name="math.add"), "inst-1"
    )

    state = await client.get_registry_state("registry1")

    assert "agent-1:math.add" in state
    assert state["agent-1:math.add"]["instance_id"] == "inst-1"