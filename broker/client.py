"""Cliente del broker sobre RPC TCP con failover primario→standby."""
from typing import Any, Dict, List, Optional

from common import topology
from common.transport import FailoverRpcClient


class BrokerClient:
    """Cliente nativo del broker con conmutación automática entre réplicas."""

    def __init__(
        self,
        addresses: Optional[list[tuple[str, int]]] = None,
        *,
        timeout_s: float = 10.0,
    ) -> None:
        if addresses is None:
            addresses = topology.addresses(topology.ROLE_BROKER)
        self._client = FailoverRpcClient(addresses, timeout_s=timeout_s)

    async def publish(self, queue: str, envelope: dict) -> str:
        """Publica un envelope en la cola indicada y retorna el message_id."""
        return await self._client.call("publish", queue, envelope)

    async def consume(self, queue: str) -> Optional[Dict[str, Any]]:
        """Consume un mensaje pendiente o retorna None si la cola está vacía."""
        return await self._client.call("consume", queue)

    async def ack(self, queue: str, delivery_id: str) -> None:
        """Confirma el procesamiento exitoso de un mensaje."""
        await self._client.call("ack", queue, delivery_id)

    async def nack(self, queue: str, delivery_id: str) -> None:
        """Rechaza un mensaje para reintento o envío a DLQ."""
        await self._client.call("nack", queue, delivery_id)

    async def stats(self) -> Dict[str, Any]:
        """Consulta las estadísticas de colas del broker."""
        return await self._client.call("stats")

    async def list_messages(
        self, limit: int = 50, queue: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Lista mensajes almacenados en el broker."""
        return await self._client.call("list_messages", limit, queue)

    async def health(self) -> Dict[str, Any]:
        """Verifica el estado de salud del broker."""
        return await self._client.call("health")

    async def close(self) -> None:
        """Cierra las conexiones RPC del cliente."""
        await self._client.close()
