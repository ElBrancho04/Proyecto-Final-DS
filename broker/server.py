"""Servidor RPC nativo del broker con replicación primario-standby."""
import asyncio
import os
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from broker.store import BrokerStore
from common.errors import PlatformError
from common.logging import log_event
from common.replication import ReplicatedNode
from common.transport import RpcServer


class BrokerServer:
    """Expone BrokerStore sobre RpcServer con mutaciones replicadas.

    El nodo replicado puede adjuntarse después de construir el servidor
    (attach_node) para resolver la dependencia circular entre ambos.
    """

    def __init__(
        self,
        store: BrokerStore,
        node: Optional[ReplicatedNode] = None,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        visibility_timeout: int = 30,
        max_attempts: int = 3,
        clock: Optional[Callable[[], float]] = None,
        start_reaper: bool = False,
        reaper_interval_s: float = 2.0,
    ) -> None:
        self._store = store
        self._node = node
        self._visibility_timeout = visibility_timeout
        self._max_attempts = max_attempts
        self.clock: Callable[[], float] = clock or time.time
        self._start_reaper = start_reaper
        self._reaper_interval_s = reaper_interval_s
        self._reaper_task: Optional[asyncio.Task[None]] = None
        self._rpc = RpcServer(
            host,
            port,
            {
                "publish": self.publish,
                "consume": self.consume,
                "ack": self.ack,
                "nack": self.nack,
                "stats": self.stats,
                "list_messages": self.list_messages,
                "health": self.health,
            },
        )

    def attach_node(self, node: ReplicatedNode) -> None:
        """Asocia el nodo replicado una vez construido."""
        self._node = node

    def _require_node(self) -> ReplicatedNode:
        if self._node is None:
            raise RuntimeError("BrokerServer sin nodo replicado adjunto")
        return self._node

    @property
    def port(self) -> int:
        """Puerto real del servidor RPC."""
        return self._rpc.port

    async def start(self) -> None:
        """Arranca el nodo replicado, el listener RPC y el reaper si se pidió."""
        node = self._require_node()
        await node.start()
        await self._rpc.start()
        if self._start_reaper and (
            self._reaper_task is None or self._reaper_task.done()
        ):
            self._reaper_task = asyncio.create_task(
                self.run_reaper_loop(), name="broker-reaper"
            )

    async def stop(self) -> None:
        """Detiene reaper, RPC y nodo replicado de forma idempotente."""
        task, self._reaper_task = self._reaper_task, None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        await self._rpc.stop()
        if self._node is not None:
            await self._node.stop()

    async def publish(self, queue: str, envelope: Dict[str, Any]) -> str:
        """Publica un mensaje mediante una mutación replicada."""
        node = self._require_node()
        return await node.apply_mutation("publish", [queue, envelope])

    async def consume(self, queue: str) -> Optional[Dict[str, Any]]:
        """Consume en el primario; el standby rechaza para evitar entregas dobles.

        La toma de exclusividad por delivery_id debe servirse únicamente desde
        el primario: atender consume en ambas réplicas duplicaría entregas.
        """
        node = self._require_node()
        if node.role != "primary":
            raise PlatformError(
                "UNAVAILABLE", "réplica en standby; el cliente conmutará al primario"
            )
        return await node.apply_mutation("consume", [queue])

    async def ack(self, queue: str, delivery_id: str) -> None:
        """Confirma un mensaje mediante una mutación replicada."""
        node = self._require_node()
        await node.apply_mutation("ack", [queue, delivery_id])

    async def nack(self, queue: str, delivery_id: str) -> None:
        """Rechaza un mensaje mediante una mutación replicada."""
        node = self._require_node()
        await node.apply_mutation("nack", [queue, delivery_id])

    async def stats(self) -> Dict[str, Any]:
        """Lectura local de estadísticas; en standby están al día por el mirror."""
        return self._store.get_stats()

    async def list_messages(
        self, limit: int = 50, queue: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Lectura local de mensajes; en standby refleja el mirror sincrónico."""
        return self._store.list_messages(limit=limit, queue=queue)

    async def health(self) -> Dict[str, Any]:
        """Estado del servicio con rol, término y estadísticas locales."""
        node = self._require_node()
        return {
            "service": "broker",
            "status": "healthy",
            "role": node.role,
            "term": node.term,
            "pid": os.getpid(),
            "stats": self._store.get_stats(),
        }

    def apply_transition(self, transition: Dict[str, Any]) -> None:
        """Aplica una transición recibida en el standby."""
        self._store.apply_transition(transition)

    def snapshot(self) -> Dict[str, Any]:
        """Retorna el snapshot completo del store."""
        return self._store.snapshot()

    def restore_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """Restaura el store desde un snapshot del primario."""
        self._store.restore_snapshot(snapshot)

    def mutate(
        self, method: str, args: List[Any]
    ) -> Tuple[Any, Dict[str, Any]]:
        """Ejecuta una mutación local y retorna resultado y transición."""
        if method == "publish":
            if len(args) < 2 or not isinstance(args[1], dict):
                raise PlatformError(
                    "INVALID_PAYLOAD", "publish requiere queue y envelope"
                )
            queue, envelope = args[0], args[1]
            message_id = self._store.publish(queue, envelope)
            row = self._store.get_message(message_id)
            transition = {
                "op": "publish",
                "message_id": message_id,
                "queue": queue,
                "payload": envelope,
                "created_at": row["created_at"],
            }
            return message_id, transition

        if method == "consume":
            if not args:
                raise PlatformError("INVALID_PAYLOAD", "consume requiere queue")
            queue = args[0]
            now = self.clock()
            message = self._store.consume(
                queue,
                visibility_timeout=self._visibility_timeout,
                now=now,
            )
            if message is None:
                return None, {"op": "noop"}
            row = self._store.get_message_by_delivery(message["delivery_id"])
            transition = {
                "op": "consume",
                "message_id": row["message_id"],
                "delivery_id": message["delivery_id"],
                "visible_at": now + self._visibility_timeout,
                "queue": queue,
            }
            return message, transition

        if method == "ack":
            if len(args) < 2:
                raise PlatformError(
                    "INVALID_PAYLOAD", "ack requiere queue y delivery_id"
                )
            queue, delivery_id = args[0], args[1]
            self._store.ack(queue, delivery_id)
            return None, {"op": "ack", "delivery_id": delivery_id}

        if method == "nack":
            if len(args) < 2:
                raise PlatformError(
                    "INVALID_PAYLOAD", "nack requiere queue y delivery_id"
                )
            queue, delivery_id = args[0], args[1]
            row = self._store.get_message_by_delivery(delivery_id)
            if (
                row is None
                or row["status"] != "IN_FLIGHT"
                or row["queue"] != queue
            ):
                return None, {"op": "noop"}
            return None, self._apply_nack_transition(row)

        if method == "expire":
            if not args:
                raise PlatformError("INVALID_PAYLOAD", "expire requiere message_id")
            row = self._store.get_message(args[0])
            now = self.clock()
            if (
                row is None
                or row["status"] != "IN_FLIGHT"
                or row["visible_at"] is None
                or not row["visible_at"] < now
            ):
                return None, {"op": "noop"}
            return None, self._apply_nack_transition(row)

        raise PlatformError(
            "INVALID_PAYLOAD", f"Mutación desconocida: '{method}'"
        )

    def _apply_nack_transition(self, row: Dict[str, Any]) -> Dict[str, Any]:
        """Computa y aplica la transición de fallo de un mensaje IN_FLIGHT."""
        attempts = row["attempts"] + 1
        payload = row["payload"]
        if attempts >= self._max_attempts:
            capability = (
                payload.get("to_capability") if isinstance(payload, dict) else None
            ) or "unknown"
            new_status = "DLQ"
            destination = f"dlq.{capability}"
        else:
            new_status = "PENDING"
            destination = row["queue"]
        transition = {
            "op": "nack",
            "message_id": row["message_id"],
            "new_status": new_status,
            "attempts": attempts,
            "queue": destination,
        }
        self._store.apply_transition(transition)
        return transition

    async def run_reaper_loop(self) -> None:
        """Expira mensajes IN_FLIGHT vencidos; solo actúa siendo primario."""
        node = self._require_node()
        while True:
            try:
                if node.role == "primary":
                    now = self.clock()
                    for message_id in self._store.expired_in_flight_ids(now):
                        try:
                            await node.apply_mutation("expire", [message_id])
                        except PlatformError as exc:
                            if exc.code == "UNAVAILABLE":
                                break
                            log_event(
                                "REAPER_ERROR",
                                "broker",
                                error=str(exc),
                            )
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_event("REAPER_ERROR", "broker", error=str(exc))
            await asyncio.sleep(self._reaper_interval_s)
