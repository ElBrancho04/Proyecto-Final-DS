import asyncio

import pytest

from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery
from runtime import launch_agents
from runtime.bootstrap import start_platform
from sdk.platform_client import PlatformClient

CAPABILITY = "e2e.resync"


async def wait_match(client, agent_id, capability_id, timeout_s=8.0):
    """Sondea discover hasta que la capacidad del agente sea visible."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        matches = await client.discover(DiscoverQuery(capability=capability_id))
        if any(m.agent_id == agent_id for m in matches):
            return matches
        await asyncio.sleep(0.25)
    raise AssertionError(f"'{capability_id}' no visible para {agent_id}")


@pytest.mark.asyncio
async def test_registry_failure_failover_and_resync():
    """Con registry1 caído el cliente opera por failover, y el nodo relanzado
    recupera por gossip el estado publicado durante la caída."""
    client = PlatformClient()
    registered = await client.register_agent(name="e2e8")
    agent_id, token = registered["agent_id"], registered["token"]

    launch_agents.kill_service("registry1")

    # El cliente rota al siguiente nodo: la publicación y el descubrimiento continúan
    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(capability_id=CAPABILITY, name="E2E resync", tags=["e2e"]),
        "inst-e2e8",
    )
    await wait_match(client, agent_id, CAPABILITY)

    # Relanzamiento idempotente: recrea registry1 con su configuración y peers
    start_platform()

    # Resincronización: el estado publicado durante la caída llega al nodo relanzado
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10.0
    key = f"{agent_id}:{CAPABILITY}"
    while loop.time() < deadline:
        try:
            await client.renew_lease(token, agent_id)
        except PlatformError as exc:
            if exc.code != "NOT_FOUND":
                raise
        state = await client.get_registry_state("registry1")
        if key in state:
            break
        await asyncio.sleep(0.5)
    else:
        raise AssertionError("registry1 no resincronizó el estado publicado durante la caída")

    # El bump de la última renovación se propaga por gossip (~1-2 s): sondear
    # discover en lugar de una llamada única absorbe ese retraso.
    matches = await wait_match(client, agent_id, CAPABILITY, timeout_s=8.0)
    assert any(m.agent_id == agent_id for m in matches)