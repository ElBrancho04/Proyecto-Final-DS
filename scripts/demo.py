"""Demostración de los nueve escenarios de la plataforma sobre el stack de `make up`.

Recorre los escenarios en orden, restaura el stack base tras cada uno destructivo
y escribe la evidencia en docs/evidence/ como JSONL.
"""

import asyncio
import json
import os
import sys
import time
from contextlib import suppress

from common.config import JWT_SECRET
from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery
from identity.jwt_utils import issue_jwt
from runtime import launch_agents
from runtime.bootstrap import start_platform
from sdk.platform_client import PlatformClient

EVIDENCE_DIR = os.path.join("docs", "evidence")
NODES = ("registry1", "registry2", "registry3")


def _kill(name: str) -> None:
    with suppress(Exception):
        launch_agents.kill_service(name)


async def _platform_ready() -> bool:
    try:
        await PlatformClient().get_registry_state("registry1")
        return True
    except Exception:
        return False


async def _wait_entry_everywhere(client, agent_id, capability_id, timeout_s=8.0):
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


async def _wait_match(client, agent_id, capability_id, timeout_s=8.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        matches = await client.discover(DiscoverQuery(capability=capability_id))
        if any(m.agent_id == agent_id for m in matches):
            return matches
        await asyncio.sleep(0.25)
    raise AssertionError(f"'{capability_id}' no visible para {agent_id}")


def _demo_identity_file(agent_type: str) -> str:
    return os.path.abspath(os.path.join("data", "agents", f"demo-{agent_type}.json"))


async def s1_identity_restart(client, record) -> None:
    """El agent_id sobrevive al reinicio del agente (identidad persistente)."""
    identity_file = _demo_identity_file("echo-s1")
    if os.path.exists(identity_file):
        os.remove(identity_file)
    name = launch_agents.actor_name("echo", "d1")

    handle = launch_agents.spawn_agent("echo", instance_id="d1", identity_file=identity_file)
    try:
        first_id = (await handle.health.remote())["agent_id"]
        launch_agents.kill_agent(handle, name=name)

        respawned = launch_agents.spawn_agent("echo", instance_id="d1", identity_file=identity_file)
        second_id = (await respawned.health.remote())["agent_id"]

        with open(identity_file, encoding="utf-8") as f:
            token = json.load(f)["token"]
        renewed = await client.heartbeat(first_id, token)

        record(
            "identity_reused",
            same_agent_id=first_id == second_id,
            heartbeat_renewed=renewed["expires_at"] > 0,
        )
        if first_id != second_id:
            raise AssertionError("El agent_id cambió tras el reinicio")
    finally:
        _kill(name)


async def s2_gossip_replication(client, record) -> None:
    """Una publicación llega a los tres nodos de registro por gossip."""
    registered = await client.register_agent(name="demo-s2")
    agent_id, token = registered["agent_id"], registered["token"]

    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(capability_id="demo.gossip", name="demo.gossip"),
        "d2",
    )
    states = await _wait_entry_everywhere(client, agent_id, "demo.gossip")
    key = f"{agent_id}:demo.gossip"
    origins = {state[key]["origin_node"] for state in states}
    record("gossip_replicated", nodes=len(states), single_origin=len(origins) == 1)


async def s3_discovery_filters(client, record) -> None:
    """El descubrimiento filtra por capacidad, versión exacta y tags (AND)."""
    registered = await client.register_agent(name="demo-s3")
    agent_id, token = registered["agent_id"], registered["token"]

    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(
            capability_id="demo.filter", name="demo.filter", version="2.0.0", tags=["alpha", "beta"]
        ),
        "d3",
    )
    await _wait_entry_everywhere(client, agent_id, "demo.filter")

    def own(matches):
        found = [m for m in matches if m.agent_id == agent_id]
        if not found:
            raise AssertionError("Sin match propio en discover")
        return found[0]

    match = own(await client.discover(DiscoverQuery(capability="demo.filter")))
    other_version = await client.discover(DiscoverQuery(capability="demo.filter", version="1.0.0"))
    with_tags = own(await client.discover(DiscoverQuery(capability="demo.filter", tags=["alpha", "beta"])))
    unknown_tag = await client.discover(DiscoverQuery(capability="demo.filter", tags=["gamma"]))

    record(
        "discovery_filters",
        version=match.version,
        other_version_excluded=not other_version,
        tags_and_matched=bool(with_tags),
        unknown_tag_excluded=not unknown_tag,
    )


async def s4_request_response(client, record) -> None:
    """Request/response real contra el echo base con correlation_id trazable."""
    reply = await client.request("echo.text", {"text": "demo"}, timeout_s=5)
    record(
        "request_response",
        type=reply["type"],
        payload=reply["payload"],
        has_correlation_id=bool(reply["correlation_id"]),
    )
    if reply["type"] != "response" or reply["payload"] != {"text": "demo"}:
        raise AssertionError("Respuesta inesperada del echo")


async def s5_overload_reject(client, record) -> None:
    """Con MathAgent detenido, math.add responde un rechazo explícito con correlation_id."""
    reject_name = launch_agents.actor_name("reject", "d5")
    _kill("agent-math-base")
    launch_agents.spawn_agent("reject", instance_id="d5")
    try:
        reply = await client.request("math.add", {"a": 1, "b": 2}, timeout_s=5)
        record(
            "overload_reject",
            code=reply["payload"]["code"],
            retryable=reply["payload"]["retryable"],
            has_correlation_id=bool(reply["correlation_id"]),
        )
        if reply["type"] != "reject" or reply["payload"]["code"] != "OVERLOADED":
            raise AssertionError("math.add no respondió el rechazo esperado")
    finally:
        _kill(reject_name)
        launch_agents.spawn_agent("math", instance_id="base")

    restored = await client.request("math.add", {"a": 3, "b": 4}, timeout_s=5)
    record("math_restored", result=restored["payload"].get("result"))
    if restored["payload"].get("result") != 7:
        raise AssertionError("MathAgent no quedó restaurado")


async def s6_instance_replacement(client, record) -> None:
    """El único servidor de math.mul muere y un reemplazo tardío completa el flujo."""
    with open(os.path.abspath(os.path.join("data", "agents", "failover.json")), encoding="utf-8") as f:
        identity = json.load(f)
    # Fija la expiración del lease del agente a punto de morir: sin esto, una entrada
    # ya vencida convertiría el reintento en UNAVAILABLE prematuro
    await client.renew_lease(identity["token"], identity["agent_id"])

    launch_agents.kill_service("agent-failover-base")
    task_id = await client.create_task(steps=["math.mul"], input_data={"a": 3, "b": 4})
    replacement = launch_agents.actor_name("failover", "d6")
    try:
        # El primer intento agota su timeout contra una cola sin consumidor; el
        # reemplazo entra después de ese fallo y completa el paso
        await asyncio.sleep(12)
        launch_agents.spawn_agent("failover", instance_id="d6")
        task = await client.wait_task(task_id, timeout_s=60)
    finally:
        _kill(replacement)
        launch_agents.spawn_agent("failover", instance_id="base")

    types = [e["type"] for e in task["task_events"]]
    record(
        "instance_replacement",
        state=task["state"],
        attempt=task["steps"][0]["attempt"],
        output=task["output"],
        reassigned="STEP_REASSIGNED" in types,
    )
    if task["state"] != "COMPLETED" or task["steps"][0]["attempt"] < 2:
        raise AssertionError("El flujo no sobrevivió al reemplazo")


async def s7_multi_step_workflow(client, record) -> None:
    """El flujo echo.text -> math.add -> math.mul completa con historial ordenado."""
    task_id = await client.create_task(
        workflow="workflow.echo_math",
        input_data={"text": "demo", "a": 2, "b": 5, "k": 3},
    )
    task = await client.wait_task(task_id, timeout_s=60)
    record(
        "multi_step_workflow",
        state=task["state"],
        output=task["output"],
        steps=[s["capability_id"] for s in task["steps"]],
        events=[e["type"] for e in task["task_events"]],
    )
    if task["state"] != "COMPLETED" or task["output"] != {"result": 21}:
        raise AssertionError("El flujo multi-paso no completó como se esperaba")


async def s8_registry_failover(client, record) -> None:
    """Con registry1 caído el cliente opera por failover y el nodo relanzado resincroniza."""
    registered = await client.register_agent(name="demo-s8")
    agent_id, token = registered["agent_id"], registered["token"]

    launch_agents.kill_service("registry1")
    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(capability_id="demo.resync", name="demo.resync"),
        "d8",
    )
    await _wait_match(client, agent_id, "demo.resync")

    t0 = time.monotonic()
    start_platform()
    key = f"{agent_id}:demo.resync"
    deadline = t0 + 10.0
    while time.monotonic() < deadline:
        state = await client.get_registry_state("registry1")
        if key in state:
            break
        await asyncio.sleep(0.25)
    else:
        raise AssertionError("registry1 no resincronizó la entrada publicada durante la caída")
    record("registry_failover", resync_ms=round((time.monotonic() - t0) * 1000, 1), entries=len(state))


async def s9_auth_and_replay(client, record) -> None:
    """Mutaciones con token inválido/expirado responden AUTH_ERROR; un publish válido
    capturado puede reaplicarse tras un withdraw (F21, sin mitigar)."""
    registered = await client.register_agent(name="demo-s9")
    agent_id, token = registered["agent_id"], registered["token"]
    spec = CapabilitySpec(capability_id="demo.auth", name="demo.auth")
    expired = issue_jwt(agent_id, JWT_SECRET, ttl_s=-1)

    auth_errors = 0
    for bad_token in ("token-invalido", expired):
        try:
            await client.publish_capability(bad_token, agent_id, spec, "d9")
        except PlatformError as exc:
            auth_errors += int(exc.code == "AUTH_ERROR")

    renewed = await client.heartbeat(agent_id, token)
    await client.deactivate_agent(agent_id)
    deactivated_rejected = False
    try:
        await client.heartbeat(agent_id, renewed["token"])
    except PlatformError as exc:
        deactivated_rejected = exc.code == "AUTH_ERROR"

    # Replay: reaplicar el publish capturado tras un withdraw, con el token vigente
    await client.publish_capability(token, agent_id, spec, "d9")
    await client.withdraw_capability(token, agent_id, "demo.auth")
    await client.publish_capability(token, agent_id, spec, "d9")

    record(
        "auth_and_replay",
        auth_errors=auth_errors,
        deactivated_rejected=deactivated_rejected,
        replay_accepted=True,
    )
    if auth_errors != 2 or not deactivated_rejected:
        raise AssertionError("Los rechazos de autenticación no se comportaron como se espera")


SCENARIOS = [
    ("S1 identidad persistente", s1_identity_restart),
    ("S2 publicación replicada (gossip)", s2_gossip_replication),
    ("S3 descubrimiento por capacidad, versión y tags", s3_discovery_filters),
    ("S4 request/response con correlation_id", s4_request_response),
    ("S5 rechazo explícito con sobrecarga", s5_overload_reject),
    ("S6 reemplazo de instancia en mitad de flujo", s6_instance_replacement),
    ("S7 flujo multi-paso con historial", s7_multi_step_workflow),
    ("S8 caída de nodo de registro y resincronización", s8_registry_failover),
    ("S9 autenticación y observación de replay", s9_auth_and_replay),
]


async def run_all() -> int:
    if not await _platform_ready():
        print("La plataforma no responde. Levántala primero con 'make up'.")
        return 1

    os.makedirs(EVIDENCE_DIR, exist_ok=True)
    path = os.path.join(EVIDENCE_DIR, f"demo_{time.strftime('%Y%m%d_%H%M%S')}.jsonl")
    print(f"[DEMO] inicio — evidencia: {path}")

    client = PlatformClient()
    failures = []
    with open(path, "w", encoding="utf-8") as evidence:

        def record(observation: str, **fields) -> None:
            entry = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "observation": observation, **fields}
            evidence.write(json.dumps(entry, ensure_ascii=False) + "\n")
            evidence.flush()

        for name, scenario in SCENARIOS:
            try:
                await scenario(client, record)
                print(f"[OK]    {name}")
                record("scenario_ok", scenario=name)
            except Exception as exc:
                print(f"[FALLA] {name}: {exc}")
                record("scenario_failed", scenario=name, error=str(exc))
                failures.append(name)

    passed = len(SCENARIOS) - len(failures)
    print(f"\n{passed}/{len(SCENARIOS)} escenarios superados.")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(run_all()))