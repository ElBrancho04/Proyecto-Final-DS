"""Lanzamiento y destrucción de agentes como actores Ray con nombre.

spawn_agent crea un AgentRunner detached cuyo nombre incluye el prefijo del
instance_id. kill_agent y kill_service son destrucciones abruptas.
La parada elegante del stack vive en bootstrap.
"""

from typing import Any, Optional

import ray

from agents.echo import EchoAgent
from agents.failover_agent import FailoverAgent
from agents.math_agent import MathAgent
from agents.reject_agent import RejectAgent
from agents.slow_agent import SlowAgent
from agents.workflow_agent import WorkflowAgent
from common.config import RAY_NAMESPACE
from common.errors import PlatformError
from common.ids import new_agent_id
from common.logging import log_event
from sdk.agent import AgentRunner

AGENT_REGISTRY = {
    "echo": EchoAgent,
    "math": MathAgent,
    "reject": RejectAgent,
    "slow": SlowAgent,
    "failover": FailoverAgent,
    "workflow": WorkflowAgent,
}


def actor_name(agent_type: str, instance_id: str) -> str:
    return f"agent-{agent_type}-{instance_id[:6]}"


def spawn_agent(agent_type: str, instance_id: Optional[str] = None, **kwargs: Any) -> Any:
    """Lanza un agente en su propio proceso y espera hasta que esté publicado y sirviendo.

    Con instance_id explícito el nombre del actor es determinista;
    sin él se genera un uuid7. Devuelve el handle del actor.
    """
    agent_cls = AGENT_REGISTRY.get(agent_type)
    if agent_cls is None:
        raise PlatformError("NOT_FOUND", f"Tipo de agente desconocido: '{agent_type}'")

    resolved_instance_id = instance_id or new_agent_id()
    name = actor_name(agent_type, resolved_instance_id)

    try:
        existing = ray.get_actor(name, namespace=RAY_NAMESPACE)
        log_event("AGENT_ALREADY_RUNNING", "launch_agents", correlation_id=name, actor_name=name)
        return existing
    except ValueError:
        pass

    runner = AgentRunner.options(
        name=name, namespace=RAY_NAMESPACE, lifetime="detached"
    ).remote(agent_cls, instance_id=resolved_instance_id, **kwargs)
    ray.get(runner.start.remote(), timeout=15.0)
    log_event(
        "AGENT_SPAWNED",
        "launch_agents",
        correlation_id=name,
        agent_type=agent_type,
        actor_name=name,
        instance_id=resolved_instance_id,
    )
    return runner


def kill_agent(handle: Any, name: Optional[str] = None) -> None:
    """Destruye un agente sin parada elegante: el fallo que simulan los E2E y experimentos."""
    ray.kill(handle, no_restart=True)
    log_event("AGENT_KILLED", "launch_agents", correlation_id=name or "N/A", actor_name=name)


def kill_service(name: str) -> None:
    """Mata por nombre cualquier actor del namespace (servicio del stack o agente base)."""
    actor = ray.get_actor(name, namespace=RAY_NAMESPACE)
    ray.kill(actor, no_restart=True)
    log_event("ACTOR_KILLED", "launch_agents", correlation_id=name, actor_name=name)