import os
import time
from typing import Any, Dict

import ray

from common.config import GOSSIP_S, JWT_SECRET, LEASE_S, RAY_NAMESPACE
from common.logging import log_event
from common.ray_support import connect
from broker.client import BrokerClient
from broker.service import BrokerService
from identity.service import IdentityActor
from orchestrator.service import OrchestratorActor
from registry.client import RegistryClient
from registry.node import RegistryNodeActor
from runtime.launch_agents import actor_name, spawn_agent

REGISTRY_NODES = ["registry1", "registry2", "registry3"]
SERVICES = ["identity", *REGISTRY_NODES, "broker", "orchestrator"]
BASE_AGENTS = ["echo", "math", "slow", "failover", "workflow"]
BASE_AGENT_NAMES = [actor_name(tipo, "base") for tipo in BASE_AGENTS]
STOP_ORDER = [*BASE_AGENT_NAMES, *SERVICES]
STOPPABLE = {*BASE_AGENT_NAMES, "broker", *REGISTRY_NODES, "orchestrator"}


def _db_path(filename: str) -> str:
    """Ruta absoluta bajo data/: el CWD de los workers de Ray no es el del driver."""
    return os.path.abspath(os.path.join("data", filename))


def _actor_options(name: str) -> Dict[str, Any]:
    return {"name": name, "namespace": RAY_NAMESPACE, "lifetime": "detached"}


def _get_or_create(name: str, factory) -> Any:
    try:
        handle = ray.get_actor(name, namespace=RAY_NAMESPACE)
        log_event("ACTOR_ALREADY_EXISTS", "bootstrap", actor_name=name)
        return handle
    except ValueError:
        handle = factory()
        log_event("ACTOR_CREATED", "bootstrap", actor_name=name)
        return handle


def _wait_actor(handle: Any, name: str, timeout_s: float = 15.0) -> Dict[str, Any]:
    """Sondea health() hasta que el actor responda; pid y node_id quedan en el log."""
    deadline = time.time() + timeout_s
    last_error: Any = None
    while time.time() < deadline:
        try:
            health = ray.get(handle.health.remote(), timeout=2.0)
            log_event(
                "ACTOR_READY",
                "bootstrap",
                actor_name=name,
                pid=health.get("pid"),
                node_id=health.get("node_id"),
            )
            return health
        except Exception as exc:
            last_error = exc
            time.sleep(0.5)
    raise RuntimeError(f"El actor '{name}' no respondió health() en {timeout_s}s ({last_error})")


def start_platform() -> None:
    connect()
    log_event("START_PLATFORM", "bootstrap")

    broker = _get_or_create(
        "broker",
        lambda: BrokerService.options(**_actor_options("broker")).remote(db_path=_db_path("broker.db")),
    )
    ray.get(broker.start.remote())
    _wait_actor(broker, "broker")

    identity = _get_or_create(
        "identity",
        lambda: IdentityActor.options(**_actor_options("identity")).remote(
            db_path=_db_path("identity.db"), secret=JWT_SECRET
        ),
    )
    _wait_actor(identity, "identity")

    handles: Dict[str, Any] = {}
    for name in REGISTRY_NODES:
        handles[name] = _get_or_create(
            name,
            lambda name=name: RegistryNodeActor.options(**_actor_options(name)).remote(
                node_id=name, lease_s=LEASE_S, gossip_s=GOSSIP_S, secret=JWT_SECRET
            ),
        )
    for name in REGISTRY_NODES:
        peers = [p for p in REGISTRY_NODES if p != name]
        ray.get(handles[name].start.remote(peers))
        _wait_actor(handles[name], name)

    orchestrator = _get_or_create(
        "orchestrator",
        lambda: OrchestratorActor.options(**_actor_options("orchestrator")).remote(
            db_path=_db_path("orchestrator.db"),
            registry=RegistryClient(),
            broker=BrokerClient(),
        ),
    )
    ray.get(orchestrator.start.remote())
    _wait_actor(orchestrator, "orchestrator")

    for agent_type in BASE_AGENTS:
        spawn_agent(agent_type, instance_id="base")

    log_event("PLATFORM_READY", "bootstrap", services=SERVICES, base_agents=BASE_AGENTS)


def stop_platform() -> None:
    log_event("STOP_PLATFORM", "bootstrap")
    try:
        ray.init(address="auto", namespace=RAY_NAMESPACE, ignore_reinit_error=True)
    except Exception as exc:
        log_event("STOP_PLATFORM_NO_CLUSTER", "bootstrap", error=str(exc))
        return

    # Los agentes dependen de los servicios: mueren primero
    for name in STOP_ORDER:
        try:
            actor = ray.get_actor(name, namespace=RAY_NAMESPACE)
        except ValueError:
            continue

        if name in STOPPABLE:
            try:
                ray.get(actor.stop.remote(), timeout=2.0)
            except Exception:
                pass
        try:
            ray.kill(actor, no_restart=True)
            log_event("ACTOR_KILLED", "bootstrap", actor_name=name)
        except Exception:
            pass

    if ray.is_initialized():
        ray.shutdown()


if __name__ == "__main__":
    start_platform()
    print("Plataforma levantada con éxito en Ray.")