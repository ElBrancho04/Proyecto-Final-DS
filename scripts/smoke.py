"""Verificación de integración del stack completo.

Ejecuta cuatro comprobaciones contra la plataforma levantada con `make up`:
identidad, convergencia del gossip entre nodos de registro, una tarea que cruza
orquestador + broker + bus hasta COMPLETED, y el camino de fallo sin instancia.
"""

import asyncio
import sys

from broker.client import BrokerClient
from common import ray_support
from common.models import CapabilitySpec, DiscoverQuery
from identity.client import IdentityClient
from registry.client import RegistryClient
from sdk.messaging import MessageBus
from sdk.platform_client import PlatformClient

DISCOVER_TIMEOUT_S = 5.0
DISCOVER_POLL_S = 0.5
GOSSIP_SETTLE_S = 1.5
TASK_TIMEOUT_S = 30.0


async def check_identity(identity: IdentityClient, state: dict) -> None:
    """S1: registro de identidad y verificación del token emitido."""
    registered = await identity.register_agent(name="smoke")
    claims = await identity.verify_token(registered["token"])
    if claims.agent_id != registered["agent_id"]:
        raise AssertionError("verify_token devolvió un agent_id distinto al registrado")
    state.update(agent_id=registered["agent_id"], token=registered["token"])


async def check_gossip(registry: RegistryClient, state: dict) -> None:
    """S2: publicación visible por descubrimiento tras converger el gossip."""
    await registry.publish(
        state["token"],
        state["agent_id"],
        CapabilitySpec(capability_id="smoke.cap", name="smoke.cap"),
        "smoke-inst-1",
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + DISCOVER_TIMEOUT_S
    matches = []
    while loop.time() < deadline:
        matches = await registry.discover(DiscoverQuery(capability="smoke.cap"))
        if matches:
            break
        await asyncio.sleep(DISCOVER_POLL_S)
    if not matches or matches[0].agent_id != state["agent_id"]:
        raise AssertionError("smoke.cap no convergió en los nodos de registro")
    # Margen para que el estado llegue a los tres nodos antes de la tarea de S3
    await asyncio.sleep(GOSSIP_SETTLE_S)


async def multiply_handler(capability_id: str, payload: dict, envelope: dict) -> dict:
    return {"result": payload["x"] * payload["y"]}


async def check_full_task(client: PlatformClient, broker: BrokerClient) -> None:
    """S3: tarea COMPLETED servida por un bus local a través del orquestador y el broker."""
    server_bus = MessageBus("smoke-agent", broker)
    server_task = asyncio.create_task(
        server_bus.serve("smoke.cap", multiply_handler, max_concurrency=5)
    )
    try:
        task_id = await client.create_task(steps=["smoke.cap"], input_data={"x": 6, "y": 7})
        task = await client.wait_task(task_id, timeout_s=TASK_TIMEOUT_S)
        if task["state"] != "COMPLETED":
            raise AssertionError(f"la tarea terminó en {task['state']}")
        if task["output"] != {"result": 42}:
            raise AssertionError(f"output inesperado: {task['output']}")
    finally:
        server_task.cancel()
        await asyncio.gather(server_task, return_exceptions=True)


async def check_unavailable(client: PlatformClient) -> None:
    """S4: capacidad jamás publicada → FAILED por UNAVAILABLE, sin publicar en cap.*."""
    task_id = await client.create_task(steps=["ghost.cap"], input_data={})
    task = await client.wait_task(task_id, timeout_s=TASK_TIMEOUT_S)
    if task["state"] != "FAILED":
        raise AssertionError(f"la tarea terminó en {task['state']}")
    error = task["steps"][0]["error"]["error"]
    if "UNAVAILABLE" not in error:
        raise AssertionError(f"error inesperado en el paso: {error}")


async def run_all() -> int:
    try:
        ray_support.connect()
    except Exception as exc:
        print(f"No hay clúster disponible: {exc}")
        print("Levanta la plataforma primero con 'make up'.")
        return 1

    identity = IdentityClient()
    registry = RegistryClient()
    client = PlatformClient()
    broker = BrokerClient()
    state: dict = {}
    results = []

    checks = [
        ("S1 identidad", check_identity(identity, state)),
        ("S2 gossip", check_gossip(registry, state)),
        ("S3 tarea completa", check_full_task(client, broker)),
        ("S4 fallo sin instancia", check_unavailable(client)),
    ]
    for name, coro in checks:
        try:
            await coro
            print(f"[OK]    {name}")
            results.append(True)
        except Exception as exc:
            print(f"[FALLA] {name}: {exc}")
            results.append(False)

    passed = sum(results)
    print(f"\n{passed}/{len(results)} verificaciones superadas.")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(run_all()))