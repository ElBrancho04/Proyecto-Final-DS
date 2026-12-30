"""Tests del cliente nativo de registro sobre RPC TCP con failover."""
import pytest

from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery, Match
from common.transport import TransportError
from registry.client import NativeRegistryClient, RegistryClient
from registry.node import RegistryNodeService
from registry.server import RegistryServer
from identity.jwt_utils import issue_jwt

SECRET = "test-secret-32-bytes-for-hs256-rfc7518"


def spec(capability_id="math.add"):
    return CapabilitySpec(capability_id=capability_id, name=capability_id)


async def make_servers(n: int = 3):
    services = [
        RegistryNodeService(
            node_id=f"registry{index}",
            lease_s=15,
            gossip_s=3600,
            purge_interval_s=3600,
            secret=SECRET,
        )
        for index in range(1, n + 1)
    ]
    servers = [
        RegistryServer(service, host="127.0.0.1", port=0, peer_addresses=[])
        for service in services
    ]
    for server in servers:
        await server.start()
    return services, servers


async def stop_servers(servers) -> None:
    for server in reversed(servers):
        await server.stop()


async def make_cluster(n: int = 3):
    services, servers = await make_servers(n)
    addresses = [("127.0.0.1", server.port) for server in servers]
    return services, servers, addresses


class RecordingRpc:
    """Envoltorio de RpcClient que registra el orden de llamadas por nodo."""

    def __init__(self, inner, name: str, calls: list) -> None:
        self._inner = inner
        self._name = name
        self._calls = calls

    async def call(self, method: str, *args):
        self._calls.append((self._name, method))
        return await self._inner.call(method, *args)

    async def close(self) -> None:
        await self._inner.close()


def instrument(client: RegistryClient):
    calls = []
    client._clients = [
        RecordingRpc(inner, f"registry{index}", calls)
        for index, inner in enumerate(client._clients, start=1)
    ]
    return calls


def token_for(agent_id: str) -> str:
    return issue_jwt(agent_id, SECRET)


@pytest.mark.asyncio
async def test_round_robin_rotates_between_nodes():
    services, servers, addresses = await make_cluster(3)
    client = RegistryClient(addresses, timeout_s=1.0)
    calls = instrument(client)
    try:
        for index, agent_id in enumerate(("agent-1", "agent-2", "agent-3"), start=1):
            await client.publish(
                token_for(agent_id), agent_id, spec(), f"inst-{index}"
            )

        assert calls == [
            ("registry1", "publish"),
            ("registry2", "publish"),
            ("registry3", "publish"),
        ]
        for service, agent_id in zip(services, ("agent-1", "agent-2", "agent-3")):
            assert len(service.state) == 1
            assert next(iter(service.state)).startswith(agent_id)
    finally:
        await client.close()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_discover_returns_match_models():
    services, servers, addresses = await make_cluster(1)
    client = RegistryClient(addresses, timeout_s=1.0)
    try:
        token = token_for("agent-1")
        await client.publish(token, "agent-1", spec("math.add"), "inst-1")
        matches = await client.discover(DiscoverQuery(capability="math.add"))

        assert len(matches) == 1
        assert isinstance(matches[0], Match)
        assert matches[0].agent_id == "agent-1"
        assert matches[0].instance_id == "inst-1"
        assert matches[0].capability_id == "math.add"
    finally:
        await client.close()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_failover_on_dead_nodes_and_continued_rotation():
    services, servers, addresses = await make_cluster(3)
    await servers[0].stop()
    await servers[2].stop()
    client = RegistryClient(addresses, timeout_s=1.0)
    calls = instrument(client)
    try:
        await client.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
        matches = await client.discover(DiscoverQuery(capability="math.add"))

        assert calls == [
            ("registry1", "publish"),
            ("registry2", "publish"),
            ("registry3", "discover"),
            ("registry1", "discover"),
            ("registry2", "discover"),
        ]
        assert [match.agent_id for match in matches] == ["agent-1"]
    finally:
        await client.close()
        for server in (servers[0], servers[2]):
            await server.stop()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_auth_error_propagates_without_failover():
    _, servers, addresses = await make_cluster(3)
    client = RegistryClient(addresses, timeout_s=1.0)
    calls = instrument(client)
    try:
        with pytest.raises(PlatformError) as exc:
            await client.publish("token-invalido", "agent-1", spec(), "inst-1")

        assert exc.value.code == "AUTH_ERROR"
        assert calls == [("registry1", "publish")]
    finally:
        await client.close()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_renew_not_found_propagates_without_failover():
    _, servers, addresses = await make_cluster(3)
    client = RegistryClient(addresses, timeout_s=1.0)
    calls = instrument(client)
    try:
        await client.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
        with pytest.raises(PlatformError) as exc:
            await client.renew(token_for("ghost"), "ghost")

        assert exc.value.code == "NOT_FOUND"
        assert calls == [("registry1", "publish"), ("registry2", "renew")]
    finally:
        await client.close()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_all_nodes_down_raises_registry_unavailable():
    _, servers, addresses = await make_cluster(3)
    for server in servers:
        await server.stop()
    client = RegistryClient(addresses, timeout_s=1.0)
    calls = instrument(client)
    try:
        with pytest.raises(PlatformError) as exc:
            await client.discover(DiscoverQuery(capability="math.add"))

        assert exc.value.code == "REGISTRY_UNAVAILABLE"
        assert [node for node, _ in calls] == [
            "registry1",
            "registry2",
            "registry3",
        ]
        assert isinstance(exc.value.__cause__, TransportError)
        assert "No se pudo conectar" in exc.value.details
    finally:
        await client.close()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_get_state_targets_selected_node_without_rotation():
    _, servers, addresses = await make_cluster(3)
    client = RegistryClient(addresses, timeout_s=1.0)
    try:
        for index, agent_id in enumerate(("agent-1", "agent-2"), start=1):
            await client.publish(
                token_for(agent_id), agent_id, spec(), f"inst-{index}"
            )

        state2 = await client.get_state("registry2")
        assert len(state2) == 1
        assert next(iter(state2)).startswith("agent-2")

        with pytest.raises(PlatformError) as exc:
            await client.get_state("registry4")
        assert exc.value.code == "NOT_FOUND"
    finally:
        await client.close()
        await stop_servers(servers)


@pytest.mark.asyncio
async def test_native_registry_client_round_trips_matches_and_state():
    _, servers, addresses = await make_cluster(1)
    client = NativeRegistryClient(addresses, timeout_s=1.0)
    try:
        await client.publish(
            token_for("agent-1"), "agent-1", spec("math.add"), "inst-1"
        )
        matches = await client.discover(DiscoverQuery(capability="math.add"))

        assert len(matches) == 1
        assert isinstance(matches[0], Match)
        assert matches[0].agent_id == "agent-1"
        assert matches[0].instance_id == "inst-1"

        state = await client.get_state(addresses[0])
        assert len(state) == 1
        assert next(iter(state)).startswith("agent-1")
    finally:
        await client.close()
        await stop_servers(servers)
