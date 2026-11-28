import pytest

from common import ray_support
from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery
from identity.jwt_utils import issue_jwt
from registry.client import RegistryClient
from registry.node import RegistryNodeService

SECRET = "test-secret-32-bytes-for-hs256-rfc7518"
LEASE = 15.0
T0 = 1000.0


class FakeClock:
    def __init__(self, now: float = T0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class FakeCluster:
    """Sustituto de ray_support.call_async: enruta por nombre de nodo a services en memoria.

    Un nodo muerto se simula con None y falla como fallaría Ray: una excepción de
    infraestructura, nunca PlatformError. Registra el orden de las llamadas.
    """

    def __init__(self) -> None:
        self.nodes = {}
        self.calls = []

    def add(self, service) -> None:
        self.nodes[service.node_id] = service

    def kill(self, name: str) -> None:
        self.nodes[name] = None

    async def call_async(self, node: str, method: str, *args, **kwargs):
        self.calls.append((node, method))
        target = self.nodes.get(node)
        if target is None:
            raise RuntimeError(f"actor '{node}' no disponible")
        return await getattr(target, method)(*args, **kwargs)


def make_service(node_id: str) -> RegistryNodeService:
    service = RegistryNodeService(node_id=node_id, lease_s=LEASE, secret=SECRET)
    service._now = FakeClock()
    return service


def token_for(agent_id: str) -> str:
    return issue_jwt(agent_id, SECRET)


def spec(capability_id="math.add"):
    return CapabilitySpec(capability_id=capability_id, name=capability_id)


@pytest.fixture
def cluster(monkeypatch):
    fake = FakeCluster()
    for node_id in ("registry1", "registry2", "registry3"):
        fake.add(make_service(node_id))
    monkeypatch.setattr(ray_support, "call_async", fake.call_async)
    return fake


@pytest.mark.asyncio
async def test_round_robin_rotates_between_nodes(cluster):
    client = RegistryClient()

    await client.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
    await client.discover(DiscoverQuery(capability="math.add"))

    assert cluster.calls == [("registry1", "publish"), ("registry2", "discover")]


@pytest.mark.asyncio
async def test_failover_on_dead_nodes_and_continued_rotation(cluster):
    # Con registry1 y registry3 caídos, publish y discover fallan over hasta registry2
    # y el llamador recibe la respuesta sin enterarse de los intentos intermedios.
    cluster.kill("registry1")
    cluster.kill("registry3")
    client = RegistryClient()

    await client.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
    matches = await client.discover(DiscoverQuery(capability="math.add"))

    assert cluster.calls == [
        ("registry1", "publish"),
        ("registry2", "publish"),
        ("registry3", "discover"),  # el índice siguió rotando tras el failover del publish
        ("registry1", "discover"),
        ("registry2", "discover"),
    ]
    assert [m.agent_id for m in matches] == ["agent-1"]


@pytest.mark.asyncio
async def test_auth_error_propagates_without_failover(cluster):
    client = RegistryClient()

    with pytest.raises(PlatformError) as exc:
        await client.publish("token-invalido", "agent-1", spec(), "inst-1")

    assert exc.value.code == "AUTH_ERROR"
    # Respuesta de aplicación: un solo intento, ningún otro nodo consultado.
    assert cluster.calls == [("registry1", "publish")]


@pytest.mark.asyncio
async def test_renew_not_found_propagates_without_failover(cluster):
    # Sin failover ante NOT_FOUND: reintentar en otra réplica contradiría el protocolo
    # de auto-reconstrucción (el agente debe re-publicar, no buscar quién lo conserve).
    client = RegistryClient()
    await client.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")  # → registry1

    with pytest.raises(PlatformError) as exc:
        await client.renew(token_for("ghost"), "ghost")

    assert exc.value.code == "NOT_FOUND"
    assert cluster.calls == [("registry1", "publish"), ("registry2", "renew")]


@pytest.mark.asyncio
async def test_all_nodes_down_raises_registry_unavailable(cluster):
    for name in ("registry1", "registry2", "registry3"):
        cluster.kill(name)
    client = RegistryClient()

    with pytest.raises(PlatformError) as exc:
        await client.discover(DiscoverQuery(capability="math.add"))

    assert exc.value.code == "REGISTRY_UNAVAILABLE"
    assert [node for node, _ in cluster.calls] == ["registry1", "registry2", "registry3"]
    assert "registry3" in exc.value.details  # el último error queda en el mensaje
    assert isinstance(exc.value.__cause__, RuntimeError)