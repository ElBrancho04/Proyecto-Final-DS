from typing import Any, Dict, List, Optional
import ray
from common import ray_support
from common.config import RAY_NAMESPACE
from common.errors import PlatformError
from common.transport import FailoverRpcClient


class BrokerClient:
    """Cliente de acceso al actor BrokerService de Ray con soporte async y utilidades síncronas."""

    def __init__(self, actor_name: str = "broker", namespace: str = RAY_NAMESPACE, actor_handle: Any = None):
        self.actor_name = actor_name
        self.namespace = namespace
        self._actor = actor_handle

    def _get_actor(self):
        """Resuelve el handle del actor del broker en Ray si aún no está en caché."""
        if self._actor is not None:
            return self._actor
        try:
            self._actor = ray_support.get_handle(self.actor_name, self.namespace)
            return self._actor
        except Exception as exc:
            raise PlatformError("BROKER_UNAVAILABLE", f"No se pudo obtener el actor '{self.actor_name}': {exc}") from exc

    def reset_handle(self) -> None:
        """Limpia el handle cacheado para forzar una nueva resolución ante fallos o reinicios."""
        self._actor = None
        ray_support.reset_handle(self.actor_name, self.namespace)

    async def _call_async(self, method_name: str, *args, **kwargs) -> Any:
        """Ejecuta un método remoto del actor BrokerService de forma no bloqueante en asyncio."""
        for attempt in range(2):
            actor = self._get_actor()
            method = getattr(actor, method_name)
            try:
                return await method.remote(*args, **kwargs)
            except PlatformError:
                raise
            except Exception as exc:
                self.reset_handle()
                if attempt == 1:
                    raise PlatformError("BROKER_RPC_ERROR", f"Error en '{method_name}': {exc}") from exc

    def _call_sync(self, method_name: str, *args, **kwargs) -> Any:
        """Ejecuta un método remoto del actor BrokerService de forma síncrona."""
        for attempt in range(2):
            actor = self._get_actor()
            method = getattr(actor, method_name)
            obj_ref = method.remote(*args, **kwargs)
            try:
                return ray.get(obj_ref)
            except PlatformError:
                raise
            except Exception as exc:
                self.reset_handle()
                if attempt == 1:
                    raise PlatformError("BROKER_RPC_ERROR", f"Error en '{method_name}': {exc}") from exc

    async def publish(self, queue: str, envelope: dict) -> str:
        """Publica un envelope en la cola indicada y retorna el message_id."""
        return await self._call_async("publish", queue, envelope)

    async def consume(self, queue: str) -> Optional[Dict[str, Any]]:
        """Consume un mensaje pendiente de la cola indicada (o None si está vacía)."""
        return await self._call_async("consume", queue)

    async def ack(self, queue: str, delivery_id: str) -> None:
        """Confirma el procesamiento exitoso de un mensaje."""
        await self._call_async("ack", queue, delivery_id)

    async def nack(self, queue: str, delivery_id: str) -> None:
        """Rechaza un mensaje para reintento o envío a DLQ."""
        await self._call_async("nack", queue, delivery_id)

    async def stats(self) -> Dict[str, Any]:
        """Consulta las estadísticas de colas del broker."""
        return await self._call_async("stats")

    async def list_messages(self, limit: int = 50, queue: Optional[str] = None) -> List[Dict[str, Any]]:
        """Lista mensajes almacenados en el broker."""
        return await self._call_async("list_messages", limit=limit, queue=queue)

    async def health(self) -> Dict[str, Any]:
        """Verifica el estado de salud del broker."""
        return await self._call_async("health")

    # --- Variantes síncronas explícitas ---

    def publish_sync(self, queue: str, envelope: dict) -> str:
        return self._call_sync("publish", queue, envelope)

    def consume_sync(self, queue: str) -> Optional[Dict[str, Any]]:
        return self._call_sync("consume", queue)

    def ack_sync(self, queue: str, delivery_id: str) -> None:
        self._call_sync("ack", queue, delivery_id)

    def nack_sync(self, queue: str, delivery_id: str) -> None:
        self._call_sync("nack", queue, delivery_id)


class NativeBrokerClient:
    """Cliente nativo del broker (Fase 2): FailoverRpcClient sobre la topología.

    Misma interfaz async que BrokerClient (publish/consume/ack/nack/stats/
    list_messages/health) para que MessageBus pueda usarlo indistintamente
    cuando se complete el corte (Bloque 6).
    """

    def __init__(
        self,
        addresses: list[tuple[str, int]] | None = None,
        *,
        timeout_s: float = 10.0,
    ) -> None:
        if addresses is None:
            # Importación perezosa: evita cargar topología si se pasan direcciones.
            from common import topology

            addresses = topology.addresses(topology.ROLE_BROKER)
        self._client = FailoverRpcClient(addresses, timeout_s=timeout_s)

    async def publish(self, queue: str, envelope: dict) -> str:
        """Publica un envelope en la cola indicada y retorna el message_id."""
        return await self._client.call("publish", queue, envelope)

    async def consume(self, queue: str) -> dict | None:
        """Consume un mensaje pendiente o retorna None si la cola está vacía."""
        return await self._client.call("consume", queue)

    async def ack(self, queue: str, delivery_id: str) -> None:
        """Confirma el procesamiento exitoso de un mensaje."""
        await self._client.call("ack", queue, delivery_id)

    async def nack(self, queue: str, delivery_id: str) -> None:
        """Rechaza un mensaje para reintento o envío a DLQ."""
        await self._client.call("nack", queue, delivery_id)

    async def stats(self) -> dict:
        """Consulta las estadísticas de colas del broker."""
        return await self._client.call("stats")

    async def list_messages(
        self, limit: int = 50, queue: str | None = None
    ) -> list[dict]:
        """Lista mensajes almacenados en el broker."""
        return await self._client.call("list_messages", limit, queue)

    async def health(self) -> dict:
        """Verifica el estado de salud del broker."""
        return await self._client.call("health")

    async def close(self) -> None:
        """Cierra las conexiones RPC del cliente."""
        await self._client.close()
