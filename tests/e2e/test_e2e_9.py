import asyncio

import pytest

from common.config import JWT_SECRET
from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery
from identity.jwt_utils import issue_jwt
from sdk.platform_client import PlatformClient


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
async def test_mutations_reject_invalid_and_expired_tokens():
    """F20: publish/renew/withdraw con token inválido o expirado responden AUTH_ERROR."""
    client = PlatformClient()
    registered = await client.register_agent(name="e2e9")
    agent_id = registered["agent_id"]
    spec = CapabilitySpec(capability_id="e2e.auth", name="E2E auth")

    # Firmado con el secreto real pero ya vencido: cruza la frontera de autenticación
    expired = issue_jwt(agent_id, JWT_SECRET, ttl_s=-1)

    with pytest.raises(PlatformError) as exc:
        await client.publish_capability("token-invalido", agent_id, spec, "inst-e2e9")
    assert exc.value.code == "AUTH_ERROR"

    with pytest.raises(PlatformError) as exc:
        await client.publish_capability(expired, agent_id, spec, "inst-e2e9")
    assert exc.value.code == "AUTH_ERROR"

    with pytest.raises(PlatformError) as exc:
        await client.renew_lease("token-invalido", agent_id)
    assert exc.value.code == "AUTH_ERROR"

    with pytest.raises(PlatformError) as exc:
        await client.renew_lease(expired, agent_id)
    assert exc.value.code == "AUTH_ERROR"

    with pytest.raises(PlatformError) as exc:
        await client.withdraw_capability("token-invalido", agent_id, "e2e.auth")
    assert exc.value.code == "AUTH_ERROR"


@pytest.mark.asyncio
async def test_heartbeat_fails_after_deactivation():
    """F20: la verificación fuerte consulta el estado; un agente desactivado no renueva."""
    client = PlatformClient()
    registered = await client.register_agent(name="e2e9-deact")
    agent_id, token = registered["agent_id"], registered["token"]

    renewed = await client.heartbeat(agent_id, token)  # control: el agente activo renueva
    assert renewed["expires_at"] > 0

    await client.deactivate_agent(agent_id)

    with pytest.raises(PlatformError) as exc:
        await client.heartbeat(agent_id, token)
    assert exc.value.code == "AUTH_ERROR"

    # También el token reemitido antes de la desactivación
    with pytest.raises(PlatformError) as exc:
        await client.heartbeat(agent_id, renewed["token"])
    assert exc.value.code == "AUTH_ERROR"


@pytest.mark.asyncio
async def test_replay_of_withdrawn_publish_is_accepted():
    """F21 observado, sin mitigar: sin nonce, un publish válido capturado puede
    reaplicarse después de un withdraw mientras el token siga vigente."""
    client = PlatformClient()
    registered = await client.register_agent(name="e2e9-replay")
    agent_id, token = registered["agent_id"], registered["token"]
    spec = CapabilitySpec(capability_id="e2e.replay", name="E2E replay", tags=["e2e"])

    await client.publish_capability(token, agent_id, spec, "inst-e2e9")
    await wait_match(client, agent_id, "e2e.replay")

    await client.withdraw_capability(token, agent_id, "e2e.replay")
    # Sin tumbas: la entrada desaparece de discover cuando su lease vence (~15 s)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 20.0
    while loop.time() < deadline:
        if not await client.discover(DiscoverQuery(capability="e2e.replay")):
            break
        await asyncio.sleep(0.5)
    else:
        raise AssertionError("La entrada retirada siguió visible tras el plazo de lease")

    # Reaplicación del publish capturado: aceptada y visible de nuevo
    await client.publish_capability(token, agent_id, spec, "inst-e2e9")
    matches = await wait_match(client, agent_id, "e2e.replay")
    replayed = next(m for m in matches if m.agent_id == agent_id)
    assert replayed.instance_id == "inst-e2e9"