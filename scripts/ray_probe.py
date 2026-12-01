"""Sondas del comportamiento de Ray ante la muerte de actores (EXP-1).

Crea actores de prueba propios —sin tocar los servicios del stack—, los mata y
observa. Escribe la evidencia en docs/evidence/ como JSONL.
"""

import asyncio
import json
import os
import time

import ray

NAMESPACE = "plataforma"
PROBE_NAME = "exp1-probe"
EVIDENCE_DIR = os.path.join("docs", "evidence")


class ProbeActor:
    def ping(self) -> dict:
        return {"pid": os.getpid()}

    async def slow(self, seconds: float) -> str:
        await asyncio.sleep(seconds)
        return "done"


def _name_exists(name: str) -> bool:
    try:
        ray.get_actor(name, namespace=NAMESPACE)
        return True
    except ValueError:
        return False


async def run_probes(record) -> None:
    probe = ray.remote(ProbeActor)
    actor = probe.options(name=PROBE_NAME, namespace=NAMESPACE, lifetime="detached").remote()
    record("actor_created", **ray.get(actor.ping.remote(), timeout=5))

    # Llamada en vuelo cuando el actor muere
    ref = actor.slow.remote(5)
    await asyncio.sleep(1.0)
    killed_at = time.monotonic()
    ray.kill(actor, no_restart=True)
    try:
        await ref
        record("pending_call_after_kill", outcome="sin_error")
    except Exception as exc:
        record(
            "pending_call_after_kill",
            outcome=type(exc).__name__,
            detection_ms=round((time.monotonic() - killed_at) * 1000, 1),
        )

    # Llamada posterior con el handle cacheado
    try:
        ray.get(actor.ping.remote(), timeout=5)
        record("cached_handle_call_after_kill", outcome="sin_error")
    except Exception as exc:
        record("cached_handle_call_after_kill", outcome=type(exc).__name__)

    # Nombre libre y sin reinicio del actor detached
    record("actor_name_after_kill", outcome="libre" if not _name_exists(PROBE_NAME) else "ocupado")
    await asyncio.sleep(2.0)
    record(
        "actor_name_after_kill_2s",
        outcome="libre" if not _name_exists(PROBE_NAME) else "reincorporado",
    )

    # Recrear con el mismo nombre
    actor2 = probe.options(name=PROBE_NAME, namespace=NAMESPACE, lifetime="detached").remote()
    record("actor_recreated_same_name", **ray.get(actor2.ping.remote(), timeout=5))

    # Handle viejo frente al actor recreado
    try:
        ray.get(actor.ping.remote(), timeout=5)
        record("stale_handle_after_recreate", outcome="sin_error")
    except Exception as exc:
        record("stale_handle_after_recreate", outcome=type(exc).__name__)

    fresh = ray.get_actor(PROBE_NAME, namespace=NAMESPACE)
    ray.get(fresh.ping.remote(), timeout=5)
    record("fresh_handle_after_recreate", outcome="ok")

    ray.kill(actor2, no_restart=True)
    await asyncio.sleep(1.0)
    record("cleanup", name_freed=not _name_exists(PROBE_NAME))


def main() -> int:
    try:
        ray.init(address="auto", namespace=NAMESPACE, ignore_reinit_error=True)
    except Exception as exc:
        print(f"No hay clúster disponible: {exc}")
        print("Levanta la plataforma primero con 'make up'.")
        return 1

    os.makedirs(EVIDENCE_DIR, exist_ok=True)
    path = os.path.join(EVIDENCE_DIR, f"exp1_ray_probe_{time.strftime('%Y%m%d_%H%M%S')}.jsonl")
    print("[EXP1] Comportamiento de Ray ante la muerte de actores")

    with open(path, "w", encoding="utf-8") as evidence:

        def record(observation: str, **fields) -> None:
            entry = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "observation": observation, **fields}
            evidence.write(json.dumps(entry, ensure_ascii=False) + "\n")
            evidence.flush()
            print(f"[EXP1] {observation} {json.dumps(fields, ensure_ascii=False)}")

        asyncio.run(run_probes(record))

    print(f"[EXP1] Evidencia: {path}")
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())