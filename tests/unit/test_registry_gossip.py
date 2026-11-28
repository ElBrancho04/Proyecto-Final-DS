import asyncio

import pytest

from common.models import CapabilitySpec, DiscoverQuery
from identity.jwt_utils import issue_jwt
from registry.gossip import gossip_once, run_gossip_loop
from registry.node import RegistryNodeService

SECRET = "test-secret-32-bytes-for-hs256-rfc7518"
LEASE = 15.0
T0 = 1000.0


class FakeClock:
    def __init__(self, now: float = T0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeTalk:
    """Transporte de prueba: enruta cada peer al service con su mismo nombre."""

    def __init__(self) -> None:
        self.nodes = {}

    def add(self, service) -> None:
        self.nodes[service.node_id] = service

    async def get_state(self, peer: str) -> dict:
        return await self.nodes[peer].get_state()

    async def merge(self, peer: str, state: dict) -> None:
        await self.nodes[peer].merge(state)


class FailingTalk:
    """Transporte que simula un par caído y cuenta los intentos recibidos."""

    def __init__(self) -> None:
        self.attempts = 0

    async def get_state(self, peer: str) -> dict:
        self.attempts += 1
        raise RuntimeError("peer down")

    async def merge(self, peer: str, state: dict) -> None:
        self.attempts += 1
        raise RuntimeError("peer down")


def make_service(node_id: str, clock: FakeClock) -> RegistryNodeService:
    service = RegistryNodeService(node_id=node_id, lease_s=LEASE, secret=SECRET)
    service._now = clock
    return service


def token_for(agent_id: str) -> str:
    return issue_jwt(agent_id, SECRET)


def spec(capability_id="math.add", version="1.0.0"):
    return CapabilitySpec(capability_id=capability_id, name=capability_id, version=version)


@pytest.mark.asyncio
async def test_gossip_once_pulls_peer_state():
    clock = FakeClock()
    a = make_service("registry1", clock)
    b = make_service("registry2", clock)
    talk = FakeTalk()
    talk.add(a)
    talk.add(b)

    await a.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
    await gossip_once(b, "registry1", talk)

    matches = await b.discover(DiscoverQuery(capability="math.add"))
    assert [m.agent_id for m in matches] == ["agent-1"]


@pytest.mark.asyncio
async def test_gossip_once_pushes_local_state():
    clock = FakeClock()
    a = make_service("registry1", clock)
    b = make_service("registry2", clock)
    talk = FakeTalk()
    talk.add(a)
    talk.add(b)

    await b.publish(token_for("agent-2"), "agent-2", spec(), "inst-2")
    await gossip_once(b, "registry1", talk)

    matches = await a.discover(DiscoverQuery(capability="math.add"))
    assert [m.agent_id for m in matches] == ["agent-2"]


@pytest.mark.asyncio
async def test_convergence_multi_hop():
    # Mecanismo del criterio "publish en registry1 visible en los demás": una ronda
    # basta por salto; el tiempo real de convergencia se evidencia en E2E-2/EXP-2.
    clock = FakeClock()
    a = make_service("registry1", clock)
    b = make_service("registry2", clock)
    c = make_service("registry3", clock)
    talk = FakeTalk()
    for node in (a, b, c):
        talk.add(node)

    await a.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
    await gossip_once(b, "registry1", talk)
    await gossip_once(c, "registry2", talk)

    matches = await c.discover(DiscoverQuery(capability="math.add"))
    assert [m.agent_id for m in matches] == ["agent-1"]


@pytest.mark.asyncio
async def test_renew_propagates_without_agent_contact():
    # La renovación bumpa updated_at en el origen: el gossip la difunde al resto de
    # los nodos sin que el agente hable con cada uno (decisión congelada del Bloque 3).
    clock = FakeClock()
    a = make_service("registry1", clock)
    b = make_service("registry2", clock)
    talk = FakeTalk()
    talk.add(a)
    talk.add(b)

    await a.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
    await gossip_once(b, "registry1", talk)

    clock.advance(10)
    await a.renew(token_for("agent-1"), "agent-1", load=0.5)
    await gossip_once(b, "registry1", talk)

    matches = await b.discover(DiscoverQuery(capability="math.add"))
    assert matches[0].lease_expires_at == T0 + 10 + LEASE
    assert matches[0].load == 0.5


@pytest.mark.asyncio
async def test_expired_remote_entry_merges_but_stays_invisible():
    # La "resurrección transitoria" de una entrada vencida es inofensiva: se fusiona
    # en el estado, pero el lease vencido la excluye de discover hasta que la purga.
    clock = FakeClock()
    a = make_service("registry1", clock)
    b = make_service("registry2", clock)
    talk = FakeTalk()
    talk.add(a)
    talk.add(b)

    await a.publish(token_for("agent-1"), "agent-1", spec(), "inst-1")
    clock.advance(LEASE + 1)
    await gossip_once(b, "registry1", talk)

    state = await b.get_state()
    assert "agent-1:math.add" in state
    assert await b.discover(DiscoverQuery(capability="math.add")) == []
    assert (await b.health())["alive"] == 0


@pytest.mark.asyncio
async def test_version_conflict_resolves_to_newest_on_both_nodes():
    clock = FakeClock()
    a = make_service("registry1", clock)
    b = make_service("registry2", clock)
    talk = FakeTalk()
    talk.add(a)
    talk.add(b)

    await a.publish(token_for("agent-1"), "agent-1", spec(version="1.0.0"), "inst-1")
    await gossip_once(b, "registry1", talk)

    clock.advance(10)
    await a.publish(token_for("agent-1"), "agent-1", spec(version="2.0.0"), "inst-1")
    await gossip_once(a, "registry2", talk)
    await gossip_once(b, "registry1", talk)

    for node in (a, b):
        state = await node.get_state()
        assert state["agent-1:math.add"]["version"] == "2.0.0"


@pytest.mark.asyncio
async def test_gossip_once_propagates_transport_failure():
    # gossip_once no contiene errores (es una operación); contenerlos es del bucle.
    service = make_service("registry1", FakeClock())
    with pytest.raises(RuntimeError):
        await gossip_once(service, "ghost", FailingTalk())


@pytest.mark.asyncio
async def test_loop_contains_peer_failures_and_cancels_cleanly():
    service = make_service("registry1", FakeClock())
    service.gossip_s = 0
    talk = FailingTalk()

    task = asyncio.create_task(run_gossip_loop(service, ["registry2"], talk))
    try:
        await asyncio.sleep(0.05)
        assert talk.attempts >= 1  # el bucle siguió operando tras fallos repetidos
        assert not task.done()     # un par caído nunca tumba al nodo
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_loop_skips_self_from_candidates():
    service = make_service("registry1", FakeClock())
    service.gossip_s = 0
    talk = FailingTalk()

    task = asyncio.create_task(run_gossip_loop(service, ["registry1"], talk))
    try:
        await asyncio.sleep(0.02)
        assert talk.attempts == 0
        assert not task.done()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)