"""Experimentos de caos EXP-2, EXP-3 y EXP-4 contra el stack de `make up`.

Cada experimento inyecta fallos con launch_agents, restaura el stack base en su
salida y escribe su evidencia estructurada en docs/evidence/ como JSONL. Las
mediciones filtran mensajes por task_id / idempotency_key de la propia corrida.
Nota: list_messages expone el envelope bajo la clave "payload" (columna del
store), a diferencia de consume() que lo expone como "envelope".
"""

import argparse
import asyncio
import json
import os
import time
from contextlib import suppress

from broker.client import BrokerClient
from common.models import CapabilitySpec, DiscoverQuery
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


async def _wait_event(client, task_id, event_type, timeout_s=20.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        task = await client.get_task(task_id)
        if any(e["type"] == event_type for e in task["task_events"]):
            return task
        await asyncio.sleep(0.25)
    raise AssertionError(f"El evento '{event_type}' no apareció para la tarea {task_id}")


async def _wait_message_status(broker, task_id, status, timeout_s):
    """Espera a que el mensaje de la tarea alcance el estado dado; None si expira."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while loop.time() < deadline:
        messages = await broker.list_messages(queue="cap.io.sleep", limit=100)
        mine = [m for m in messages if m["payload"].get("task_id") == task_id]
        if mine and all(m["status"] == status for m in mine):
            return mine[0]
        await asyncio.sleep(0.15)
    return None


async def _exp2(record) -> None:
    client = PlatformClient()
    registered = await client.register_agent(name="exp2")
    agent_id, token = registered["agent_id"], registered["token"]

    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(capability_id="exp2.before", name="exp2.before"),
        "inst-exp2",
    )
    await _wait_entry_everywhere(client, agent_id, "exp2.before")
    record("baseline_converged", capability="exp2.before")

    launch_agents.kill_service("registry1")
    record("registry1_killed")

    t0 = time.monotonic()
    await client.publish_capability(
        token,
        agent_id,
        CapabilitySpec(capability_id="exp2.during", name="exp2.during"),
        "inst-exp2",
    )
    record("publish_during_outage_ms", ms=round((time.monotonic() - t0) * 1000, 1))

    t0 = time.monotonic()
    await _wait_match(client, agent_id, "exp2.during")
    record("discover_during_outage_ms", ms=round((time.monotonic() - t0) * 1000, 1))

    t0 = time.monotonic()
    start_platform()
    record("relaunch_completed_ms", ms=round((time.monotonic() - t0) * 1000, 1))

    t0 = time.monotonic()
    deadline = t0 + 10.0
    while time.monotonic() < deadline:
        state = await client.get_registry_state("registry1")
        if f"{agent_id}:exp2.during" in state:
            break
        await asyncio.sleep(0.25)
    else:
        raise AssertionError("registry1 no resincronizó la entrada publicada durante la caída")
    record("resync_convergence_ms", ms=round((time.monotonic() - t0) * 1000, 1))

    state = await client.get_registry_state("registry1")
    record(
        "resync_state",
        before_present=f"{agent_id}:exp2.before" in state,
        during_present=f"{agent_id}:exp2.during" in state,
        total_entries=len(state),
        entries=sorted(state.keys()),
    )


async def _exp3_run(record, suffix: str, cold_cache: bool) -> None:
    client = PlatformClient()
    broker = BrokerClient()
    primary = launch_agents.actor_name("slow", f"exp3{suffix}")
    replacement = launch_agents.actor_name("slow", f"exp3r{suffix}")
    cold = launch_agents.actor_name("slow", f"exp3c{suffix}")
    t0 = time.monotonic()

    def elapsed() -> float:
        return round((time.monotonic() - t0) * 1000, 1)

    try:
        launch_agents.spawn_agent("slow", instance_id=f"exp3{suffix}")
        task_id = await client.create_task(steps=["io.sleep"], input_data={"seconds": 6})

        await _wait_message_status(broker, task_id, "IN_FLIGHT", timeout_s=15)
        _kill(primary)
        record("killed_mid_handler", run=suffix, elapsed_ms=elapsed(), message_status="IN_FLIGHT")

        await _wait_event(client, task_id, "STEP_RETRY", timeout_s=20)
        record("step_retry", run=suffix, elapsed_ms=elapsed())

        launch_agents.spawn_agent("slow", instance_id=f"exp3r{suffix}")
        task = await client.wait_task(task_id, timeout_s=60)
        completed_at = time.monotonic()
        record(
            "task_terminal",
            run=suffix,
            elapsed_ms=elapsed(),
            state=task["state"],
            attempt=task["steps"][0]["attempt"],
        )
        record("persisted_task", run=suffix, task=task)

        if cold_cache:
            _kill(replacement)
            record("replacement_killed_cache_lost", run=suffix, elapsed_ms=elapsed())
            # Consumidor con caché fría: re-ejecutará la reentrega de la misma clave
            launch_agents.spawn_agent("slow", instance_id=f"exp3c{suffix}")

        acked = await _wait_message_status(broker, task_id, "ACKED", timeout_s=60)
        if acked is None:
            raise AssertionError("El mensaje reentregado no llegó a ACKED")
        record(
            "redelivery",
            run=suffix,
            outcome="reexecuted" if cold_cache else "absorbed",
            # Incluye la espera del visibility timeout; el delta entre corridas (~6 s)
            # es la duración del handler re-ejecutado en la corrida B
            redelivery_ms=round((time.monotonic() - completed_at) * 1000, 1),
        )

        responses = await broker.list_messages(queue="reply.orchestrator", limit=100)
        mine = [
            m
            for m in responses
            if m["payload"].get("task_id") == task_id and m["payload"].get("type") == "response"
        ]
        recent = await broker.list_messages(queue="reply.orchestrator", limit=5)
        record(
            "orphan_responses",
            run=suffix,
            count=len(mine),
            payload=mine[-1]["payload"]["payload"] if mine else None,
            detail=[
                {
                    "correlation_id": m["payload"].get("correlation_id"),
                    "status": m["status"],
                    "created_at": m["created_at"],
                }
                for m in mine
            ],
            recent_unfiltered=[
                {
                    "correlation_id": m["payload"].get("correlation_id"),
                    "task_id": (m["payload"] or {}).get("task_id"),
                    "type": (m["payload"] or {}).get("type"),
                    "status": m["status"],
                    "created_at": m["created_at"],
                }
                for m in recent
            ],
        )
    finally:
        _kill(primary)
        _kill(replacement)
        _kill(cold)


async def _exp3(record) -> None:
    _kill("agent-slow-base")
    try:
        record("run", label="a", cold_cache=False)
        await _exp3_run(record, "a", cold_cache=False)
        record("run", label="b", cold_cache=True)
        await _exp3_run(record, "b", cold_cache=True)
    finally:
        launch_agents.spawn_agent("slow", instance_id="base")


async def _exp4(record) -> None:
    client = PlatformClient()
    broker = BrokerClient()

    # Fase A: el bus reintenta 3 veces contra el reject (4 mensajes, una clave)
    _kill("agent-math-base")
    launch_agents.spawn_agent("reject", instance_id="exp4a")
    try:
        reply = await client.request("math.add", {"a": 1, "b": 2}, timeout_s=5)
        key = reply["idempotency_key"]
        messages = await broker.list_messages(queue="cap.math.add", limit=100)
        mine = [m for m in messages if m["payload"].get("idempotency_key") == key]
        record(
            "phase_a_bus_retries",
            reply_type=reply["type"],
            code=reply["payload"]["code"],
            retryable=reply["payload"]["retryable"],
            has_correlation_id=bool(reply["correlation_id"]),
            messages=len(mine),
            single_idempotency_key=len({m["payload"]["idempotency_key"] for m in mine}) == 1,
        )
    finally:
        _kill("agent-reject-exp4a")
        launch_agents.spawn_agent("math", instance_id="base")

    # Fase B: el orquestador es la única capa de reintento -> FAILED
    _kill("agent-math-base")
    launch_agents.spawn_agent("reject", instance_id="exp4b")
    try:
        t0 = time.monotonic()
        task_id = await client.create_task(steps=["math.add"], input_data={"a": 1, "b": 2})
        task = await client.wait_task(task_id, timeout_s=30)
        messages = await broker.list_messages(queue="cap.math.add", limit=100)
        step = task["steps"][0]
        mine = [m for m in messages if m["payload"].get("idempotency_key") == step["idempotency_key"]]
        record(
            "phase_b_orchestrator_failed",
            state=task["state"],
            duration_ms=round((time.monotonic() - t0) * 1000, 1),
            attempt=step["attempt"],
            messages=len(mine),
            step_retries=[e["type"] for e in task["task_events"]].count("STEP_RETRY"),
        )
    finally:
        _kill("agent-reject-exp4b")
        launch_agents.spawn_agent("math", instance_id="base")

    # Fase C: saturación real y OVERLOADED con un solo nivel de reintento
    _kill("agent-slow-base")
    launch_agents.spawn_agent("slow", instance_id="exp4c", max_concurrency=2)
    try:
        client.bus.max_retries = 1

        # Calibración: latencia del primer serve tras el spawn.
        t0 = time.monotonic()
        probe = await client.request("io.sleep", {"seconds": 0.1}, timeout_s=20)
        record(
            "phase_c_calibration",
            ms=round((time.monotonic() - t0) * 1000, 1),
            type=probe["type"],
        )

        async def one() -> dict:
            return await client.request("io.sleep", {"seconds": 2}, timeout_s=12)

        results = await asyncio.gather(*[one() for _ in range(6)], return_exceptions=True)
        responses = [r for r in results if isinstance(r, dict) and r.get("type") == "response"]
        rejects = [r for r in results if isinstance(r, dict) and r.get("type") == "reject"]
        failures = [r for r in results if isinstance(r, BaseException)]
        keys = {r["idempotency_key"] for r in results if isinstance(r, dict)}
        messages = await broker.list_messages(queue="cap.io.sleep", limit=100)
        mine = [m for m in messages if m["payload"].get("idempotency_key") in keys]
        record(
            "phase_c_saturation",
            responses=len(responses),
            rejects=len(rejects),
            reject_codes=sorted({r["payload"]["code"] for r in rejects}),
            request_failed=len(failures),
            total_messages=len(mine),
            distinct_keys=len(keys),
        )
    finally:
        _kill("agent-slow-exp4c")
        launch_agents.spawn_agent("slow", instance_id="base")


EXPERIMENTS = {
    "exp2": ("exp2_registry_outage", _exp2),
    "exp3": ("exp3_agent_failure", _exp3),
    "exp4": ("exp4_overload_retries", _exp4),
}


def _evidence_path(label: str) -> str:
    os.makedirs(EVIDENCE_DIR, exist_ok=True)
    return os.path.join(EVIDENCE_DIR, f"{label}_{time.strftime('%Y%m%d_%H%M%S')}.jsonl")


async def _run(selected: str) -> int:
    if not await _platform_ready():
        print("La plataforma no responde. Levántala primero con 'make up'.")
        return 1

    names = list(EXPERIMENTS) if selected == "all" else [selected]
    failures = []
    for name in names:
        label, experiment = EXPERIMENTS[name]
        path = _evidence_path(label)
        print(f"\n[{name.upper()}] inicio — evidencia: {path}")
        with open(path, "w", encoding="utf-8") as evidence:

            def record(observation: str, **fields) -> None:
                entry = {
                    "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
                    "experiment": name,
                    "observation": observation,
                    **fields,
                }
                evidence.write(json.dumps(entry, ensure_ascii=False) + "\n")
                evidence.flush()
                print(f"[{name.upper()}] {observation} {json.dumps(fields, ensure_ascii=False)}")

            try:
                await experiment(record)
            except Exception as exc:
                record("experiment_error", error=str(exc))
                print(f"[{name.upper()}] ERROR: {exc}")
                failures.append(name)
        print(f"[{name.upper()}] fin — evidencia: {path}")

    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Experimentos de caos EXP-2..EXP-4")
    parser.add_argument("experiment", choices=["exp2", "exp3", "exp4", "all"], nargs="?", default="all")
    args = parser.parse_args()
    return asyncio.run(_run(args.experiment))


if __name__ == "__main__":
    import sys

    sys.exit(main())