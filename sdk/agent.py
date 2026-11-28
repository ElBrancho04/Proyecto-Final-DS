"""Clase base para agentes deterministas sobre la plataforma.

BaseAgent resuelve identidad persistente por tipo (data/agents/{tipo}.json),
publica capacidades en el registro y las sirve por el broker, manteniendo token
y leases con un ciclo periódico. AgentRunner es el actor genérico que ejecuta 
cualquier subclase dentro de un proceso de Ray.
"""

import asyncio
import json
import os
from typing import Any, Dict, List, Optional

import ray

from broker.client import BrokerClient
from common.config import RAY_NAMESPACE
from common.errors import PlatformError
from common.ids import new_agent_id
from common.logging import log_event
from common.models import CapabilitySpec
from identity.client import IdentityClient
from registry.client import RegistryClient
from sdk.messaging import MessageBus

HEARTBEAT_INTERVAL_S = 5.0

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def _default_identity_file(agent_type: str) -> str:
    """Ruta absoluta bajo la raíz del proyecto: el CWD del worker de Ray no es el del driver."""
    return os.path.join(_PROJECT_ROOT, "data", "agents", f"{agent_type}.json")

class BaseAgent:
    """Ciclo de vida común de un agente: identidad, publicación, serving y leases.

    Las subclases implementan handle(); rechazar una solicitud se hace lanzando
    Reject, y cualquier otra excepción produce INTERNAL_ERROR (en ambos casos la
    conversión a envelope la hace el MessageBus).
    """

    def __init__(
        self,
        agent_type: str,
        capabilities: List[CapabilitySpec],
        max_concurrency: int = 10,
        instance_id: Optional[str] = None,
        cycle_s: float = HEARTBEAT_INTERVAL_S,
        broker: Any = None,
        identity: Any = None,
        registry: Any = None,
        identity_file: Optional[str] = None,
    ) -> None:
        self.agent_type = agent_type
        self.capabilities = list(capabilities)
        self.max_concurrency = max_concurrency
        self.instance_id = instance_id or new_agent_id()
        self.cycle_s = cycle_s
        self._broker = broker if broker is not None else BrokerClient()
        self._identity = identity if identity is not None else IdentityClient()
        self._registry = registry if registry is not None else RegistryClient()
        self.identity_file = identity_file or _default_identity_file(agent_type)

        self.agent_id: Optional[str] = None
        self.token: Optional[str] = None
        self._expires_at: Optional[float] = None
        self._bus: Optional[MessageBus] = None
        self._serve_tasks: List[asyncio.Task] = []
        self._cycle_task: Optional[asyncio.Task] = None
        self._started = False

    # ------------------------------------------------------------------
    # Identidad persistente
    # ------------------------------------------------------------------

    def _load_identity(self) -> Optional[Dict[str, Any]]:
        try:
            with open(self.identity_file, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError):
            return None
        if isinstance(data, dict) and data.get("agent_id") and data.get("token"):
            return data
        return None

    def _save_identity(self) -> None:
        os.makedirs(os.path.dirname(self.identity_file), exist_ok=True)
        with open(self.identity_file, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "agent_id": self.agent_id,
                    "token": self.token,
                    "expires_at": self._expires_at,
                    "name": self.agent_type,
                },
                f,
            )

    async def _use_stored_identity(self) -> bool:
        stored = self._load_identity()
        if stored is None:
            return False
        self.agent_id = stored["agent_id"]
        self.token = stored["token"]
        self._expires_at = stored.get("expires_at")
        log_event(
            "AGENT_IDENTITY_REUSED",
            self.agent_type,
            correlation_id=self.agent_id,
            agent_id=self.agent_id,
        )
        return True

    async def _register_identity(self) -> None:
        registered = await self._identity.register_agent(name=self.agent_type)
        self.agent_id = registered["agent_id"]
        self.token = registered["token"]
        self._expires_at = registered.get("expires_at")
        self._save_identity()
        log_event(
            "AGENT_IDENTITY_CREATED",
            self.agent_type,
            correlation_id=self.agent_id,
            agent_id=self.agent_id,
        )

    async def _reregister_identity(self) -> None:
        old_agent_id = self.agent_id
        await self._register_identity()
        log_event(
            "AGENT_IDENTITY_REREGISTERED",
            self.agent_type,
            correlation_id=self.agent_id,
            old_agent_id=old_agent_id,
            agent_id=self.agent_id,
        )
        await self._publish_all()

    # ------------------------------------------------------------------
    # Publicación y leases
    # ------------------------------------------------------------------

    async def _publish_all(self) -> None:
        for capability in self.capabilities:
            try:
                await self._registry.publish(self.token, self.agent_id, capability, self.instance_id)
            except Exception as exc:
                # El ciclo repara una publicación fallida (renew -> NOT_FOUND -> re-publicar)
                log_event(
                    "CAPABILITY_PUBLISH_FAILED",
                    self.agent_type,
                    correlation_id=self.agent_id,
                    capability_id=capability.capability_id,
                    error=str(exc),
                )

    async def _withdraw_all(self) -> None:
        for capability in self.capabilities:
            try:
                await self._registry.withdraw(self.token, self.agent_id, capability.capability_id)
            except Exception as exc:
                # Best-effort: si falla, las entradas caducan por lease
                log_event(
                    "AGENT_WITHDRAW_FAILED",
                    self.agent_type,
                    correlation_id=self.agent_id,
                    capability_id=capability.capability_id,
                    error=str(exc),
                )

    def _load(self) -> float:
        in_flight = getattr(self._bus, "_in_flight", 0) if self._bus else 0
        if not self.max_concurrency:
            return 0.0
        return round(min(1.0, in_flight / self.max_concurrency), 3)

    async def _cycle_once(self) -> None:
        try:
            renewed = await self._identity.heartbeat(self.agent_id, self.token)
            self.token = renewed["token"]
            self._expires_at = renewed.get("expires_at")
            self._save_identity()
        except PlatformError as exc:
            if exc.code == "AUTH_ERROR":
                # Token vencido (>1 ciclo de TTL sin renovar) o identidad desconocida:
                # único camino de re-registro con nueva identidad.
                await self._reregister_identity()
                return
            log_event("AGENT_CYCLE_ERROR", self.agent_type, correlation_id=self.agent_id, error=exc.details)
        except Exception as exc:
            log_event("AGENT_CYCLE_ERROR", self.agent_type, correlation_id=self.agent_id, error=str(exc))

        try:
            await self._registry.renew(self.token, self.agent_id, load=self._load())
        except PlatformError as exc:
            if exc.code == "NOT_FOUND":
                await self._publish_all()
            else:
                log_event("AGENT_CYCLE_ERROR", self.agent_type, correlation_id=self.agent_id, error=exc.details)
        except Exception as exc:
            log_event("AGENT_CYCLE_ERROR", self.agent_type, correlation_id=self.agent_id, error=str(exc))

    async def _run_cycle(self) -> None:
        while True:
            await asyncio.sleep(self.cycle_s)
            await self._cycle_once()

    # ------------------------------------------------------------------
    # Ciclo de vida
    # ------------------------------------------------------------------

    async def start(self) -> None:
        if self._started:
            return

        if not await self._use_stored_identity():
            await self._register_identity()

        self._bus = MessageBus(self.agent_id, self._broker)
        await self._publish_all()

        self._serve_tasks = [
            asyncio.create_task(
                self._bus.serve(capability.capability_id, self.handle, max_concurrency=self.max_concurrency)
            )
            for capability in self.capabilities
        ]
        self._cycle_task = asyncio.create_task(self._run_cycle())
        self._started = True
        log_event(
            "AGENT_STARTED",
            self.agent_type,
            correlation_id=self.agent_id,
            agent_id=self.agent_id,
            instance_id=self.instance_id,
            capabilities=[c.capability_id for c in self.capabilities],
        )

    async def stop(self) -> None:
        if not self._started:
            return
        self._started = False

        tasks = [t for t in (self._cycle_task, *self._serve_tasks) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._cycle_task = None
        self._serve_tasks = []

        await self._withdraw_all()
        log_event("AGENT_STOPPED", self.agent_type, correlation_id=self.agent_id, agent_id=self.agent_id)

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        """Procesa una solicitud; las subclases deben implementarlo."""
        raise NotImplementedError("Las subclases deben implementar handle()")

    async def health(self) -> Dict[str, Any]:
        return {
            "agent_id": self.agent_id,
            "instance_id": self.instance_id,
            "capabilities": [c.capability_id for c in self.capabilities],
            "in_flight": getattr(self._bus, "_in_flight", 0) if self._bus else 0,
        }


@ray.remote(namespace=RAY_NAMESPACE)
class AgentRunner:
    """Actor genérico que ejecuta una subclase de BaseAgent en su propio proceso.

    El nombre del actor (agent-{tipo}-{instance_id[:6]}) lo asigna quien crea el
    actor; instance_id viaja como argumento porque Ray resuelve el nombre antes de
    ejecutar el constructor.
    """

    def __init__(self, agent_cls: type, **kwargs: Any) -> None:
        self._agent = agent_cls(**kwargs)

    async def start(self) -> None:
        await self._agent.start()

    async def stop(self) -> None:
        await self._agent.stop()

    async def health(self) -> Dict[str, Any]:
        return {
            **await self._agent.health(),
            "pid": os.getpid(),
            "node_id": ray.get_runtime_context().get_node_id(),
        }
