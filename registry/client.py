"""Cliente de acceso al conjunto de nodos de registro para el SDK y el orquestador."""

from typing import Any, List, Optional

from common import ray_support
from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery, Match

DEFAULT_NODES = ["registry1", "registry2", "registry3"]


class RegistryClient:
    """Acceso round-robin a los nodos de registro con failover de infraestructura.

    Una PlatformError (AUTH_ERROR, NOT_FOUND) es una respuesta de aplicación y viaja
    sin failover. Cualquier otra falla pasa al siguiente nodo; agotados todos, 
    REGISTRY_UNAVAILABLE con el último error.
    discover es de lectura eventualmente consistente.
    """

    def __init__(self, node_names: Optional[List[str]] = None) -> None:
        self.node_names = list(node_names) if node_names is not None else list(DEFAULT_NODES)
        self._index = 0

    def _next(self) -> str:
        node = self.node_names[self._index % len(self.node_names)]
        self._index += 1
        return node

    async def _call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        last_error: Optional[Exception] = None
        for _ in range(len(self.node_names)):
            node = self._next()
            try:
                return await ray_support.call_async(node, method, *args, **kwargs)
            except PlatformError:
                raise
            except Exception as exc:
                last_error = exc
        raise PlatformError(
            "REGISTRY_UNAVAILABLE",
            f"Ningún nodo de registro respondió a '{method}' ({last_error})",
        ) from last_error

    async def publish(self, token: str, agent_id: str, capability: CapabilitySpec, instance_id: str) -> None:
        await self._call("publish", token, agent_id, capability, instance_id)

    async def renew(self, token: str, agent_id: str, load: float = 0.0) -> None:
        await self._call("renew", token, agent_id, load)

    async def withdraw(self, token: str, agent_id: str, capability_id: str) -> None:
        await self._call("withdraw", token, agent_id, capability_id)

    async def discover(self, query: DiscoverQuery) -> List[Match]:
        return await self._call("discover", query)

    async def get_state(self, node: str) -> dict:
        """Estado interno de un nodo concreto (diagnóstico; no va por round-robin)."""
        return await ray_support.call_async(node, "get_state")