"""Cliente de acceso al conjunto de nodos de registro para el SDK y el orquestador."""

from typing import Any, Dict, List, Optional

from common import topology
from common.errors import PlatformError
from common.models import CapabilitySpec, DiscoverQuery, Match
from common.transport import FailoverRpcClient, RpcClient, TransportError


class RegistryClient:
    """Acceso round-robin a los nodos de registro con failover de infraestructura.

    Una PlatformError (AUTH_ERROR, NOT_FOUND) es una respuesta de aplicación y viaja
    sin failover. Cualquier fallo de transporte pasa al siguiente nodo; agotados
    todos, REGISTRY_UNAVAILABLE con el último error.
    discover es de lectura eventualmente consistente.
    """

    def __init__(
        self,
        addresses: Optional[list[tuple[str, int]]] = None,
        *,
        timeout_s: float = 10.0,
    ) -> None:
        if addresses is None:
            addresses = topology.addresses(topology.ROLE_REGISTRY)
        self._clients = [
            RpcClient(address, timeout_s=timeout_s) for address in addresses
        ]
        self._index = 0

    def _next(self) -> RpcClient:
        client = self._clients[self._index % len(self._clients)]
        self._index += 1
        return client

    async def _call(self, method: str, *args: Any) -> Any:
        last_error: Optional[Exception] = None
        for _ in range(len(self._clients)):
            client = self._next()
            try:
                return await client.call(method, *args)
            except PlatformError:
                raise
            except TransportError as exc:
                last_error = exc
        raise PlatformError(
            "REGISTRY_UNAVAILABLE",
            f"Ningún nodo de registro respondió a '{method}' ({last_error})",
        ) from last_error

    async def publish(self, token: str, agent_id: str, capability: CapabilitySpec, instance_id: str) -> None:
        await self._call("publish", token, agent_id, capability.model_dump(), instance_id)

    async def renew(self, token: str, agent_id: str, load: float = 0.0) -> None:
        await self._call("renew", token, agent_id, load)

    async def withdraw(self, token: str, agent_id: str, capability_id: str) -> None:
        await self._call("withdraw", token, agent_id, capability_id)

    async def discover(self, query: DiscoverQuery) -> List[Match]:
        matches = await self._call("discover", query.model_dump())
        return [Match.model_validate(match) for match in matches]

    async def get_state(self, node: str) -> Dict[str, Any]:
        """Estado interno de un nodo concreto (diagnóstico; sin failover)."""
        node_names = [f"registry{i}" for i in range(1, len(self._clients) + 1)]
        try:
            index = node_names.index(node)
        except ValueError as exc:
            raise PlatformError(
                "NOT_FOUND", f"Nodo de registro desconocido: '{node}'"
            ) from exc
        return await self._clients[index].call("get_state")

    async def health(self) -> Dict[str, Any]:
        return await self._call("health")

    async def close(self) -> None:
        """Cierra todas las conexiones RPC del cliente."""
        for client in self._clients:
            await client.close()


class NativeRegistryClient:
    """Cliente nativo del registro (Fase 2): FailoverRpcClient sobre la topología."""

    def __init__(
        self,
        addresses: Optional[list[tuple[str, int]]] = None,
        *,
        timeout_s: float = 10.0,
    ) -> None:
        if addresses is None:
            from common import topology

            addresses = topology.addresses(topology.ROLE_REGISTRY)
        self._timeout_s = timeout_s
        self._client = FailoverRpcClient(addresses, timeout_s=timeout_s)

    async def publish(
        self,
        token: str,
        agent_id: str,
        capability: CapabilitySpec,
        instance_id: str,
    ) -> None:
        await self._client.call(
            "publish", token, agent_id, capability.model_dump(), instance_id
        )

    async def renew(self, token: str, agent_id: str, load: float = 0.0) -> None:
        await self._client.call("renew", token, agent_id, load)

    async def withdraw(self, token: str, agent_id: str, capability_id: str) -> None:
        await self._client.call("withdraw", token, agent_id, capability_id)

    async def discover(self, query: DiscoverQuery) -> List[Match]:
        matches = await self._client.call("discover", query.model_dump())
        return [Match.model_validate(match) for match in matches]

    async def get_state(self, address: tuple[str, int]) -> Dict[str, Any]:
        """Estado interno de la dirección indicada (diagnóstico; sin failover)."""
        client = RpcClient(address, timeout_s=self._timeout_s)
        try:
            return await client.call("get_state")
        finally:
            await client.close()

    async def health(self) -> Dict[str, Any]:
        return await self._client.call("health")

    async def close(self) -> None:
        """Cierra las conexiones RPC del cliente."""
        await self._client.close()
