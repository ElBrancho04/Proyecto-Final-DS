"""Servidor RPC nativo del orquestador con replicación primario-standby."""
import asyncio
import os
from typing import Any, Dict, List, Optional

from common.logging import log_event
from common.replication import ReplicatedNode
from common.transport import RpcServer
from orchestrator.service import OrchestratorService


class OrchestratorServer:
    """Expone OrchestratorService over RPC y ejecuta tareas solo en el primario.

    Si el primario se degrada a mitad de un paso, el paso queda RUNNING en la
    última réplica y el intento en curso muere con la desconexión. La réplica
    promovida lo recupera con la misma idempotency_key en recover_pending_tasks:
    no se pierde ni se duplica el efecto.
    """

    def __init__(
        self,
        service: OrchestratorService,
        node: ReplicatedNode,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        tick_s: float = 1.0,
        role_poll_s: float = 0.2,
    ) -> None:
        self._service = service
        self._node = node
        self._tick_s = tick_s
        self._role_poll_s = role_poll_s
        self._role_task: Optional[asyncio.Task[None]] = None
        self._tick_task: Optional[asyncio.Task[None]] = None
        self._recovered_term: Optional[int] = None
        self._rpc = RpcServer(
            host,
            port,
            {
                "create_task": self.create_task,
                "get_task": self.get_task,
                "list_tasks": self.list_tasks,
                "cancel_task": self.cancel_task,
                "health": self.health,
            },
        )

    @property
    def port(self) -> int:
        """Puerto real del servidor RPC."""
        return self._rpc.port

    async def start(self) -> None:
        """Arranca nodo, listener RPC y vigilante de rol de forma idempotente."""
        await self._node.start()
        await self._rpc.start()
        if self._role_task is not None and not self._role_task.done():
            return
        self._recovered_term = None
        self._role_task = asyncio.create_task(
            self._role_loop(), name="orchestrator-role"
        )

    async def stop(self) -> None:
        """Detiene vigilante, tick y RPC de forma idempotente; no detiene el nodo."""
        role_task, self._role_task = self._role_task, None
        if role_task is not None:
            role_task.cancel()
            try:
                await role_task
            except asyncio.CancelledError:
                pass
        await self._stop_tick()
        await self._rpc.stop()
        self._recovered_term = None

    async def create_task(
        self,
        steps: Optional[List[Dict[str, Any]]] = None,
        workflow: Optional[str] = None,
        input_data: Optional[Dict[str, Any]] = None,
        flow_id: Optional[str] = None,
    ) -> str:
        return await self._service.create_task(
            steps=steps,
            workflow=workflow,
            input_data=input_data,
            flow_id=flow_id,
        )

    async def get_task(self, task_id: str) -> Dict[str, Any]:
        return await self._service.get_task(task_id)

    async def list_tasks(
        self, state: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        return await self._service.list_tasks(state=state)

    async def cancel_task(self, task_id: str) -> None:
        await self._service.cancel_task(task_id)

    async def health(self) -> Dict[str, Any]:
        return {
            **await self._service.health(),
            "role": self._node.role,
            "term": self._node.term,
            "pid": os.getpid(),
        }

    async def _stop_tick(self) -> None:
        task, self._tick_task = self._tick_task, None
        if task is None:
            return
        if not task.done():
            task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        log_event("ORCHESTRATOR_LOOP_STOPPED", "orchestrator")

    async def _role_loop(self) -> None:
        while True:
            if self._node.role == "primary":
                term = self._node.term
                if self._recovered_term != term:
                    await self._stop_tick()
                    try:
                        await self._service.recover_pending_tasks()
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        log_event(
                            "ORCHESTRATOR_RECOVERY_ERROR",
                            "orchestrator",
                            term=term,
                            error=str(exc),
                        )
                    else:
                        self._recovered_term = term
                if (
                    self._node.role == "primary"
                    and self._recovered_term == self._node.term
                    and (self._tick_task is None or self._tick_task.done())
                ):
                    self._tick_task = asyncio.create_task(
                        self._tick_loop(), name="orchestrator-tick"
                    )
                    log_event(
                        "ORCHESTRATOR_LOOP_STARTED",
                        "orchestrator",
                        term=self._node.term,
                    )
            else:
                self._recovered_term = None
                await self._stop_tick()
            await asyncio.sleep(self._role_poll_s)

    async def _tick_loop(self) -> None:
        while True:
            if self._node.role != "primary":
                return
            try:
                await self._service.run_pending_tasks()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log_event("ORCHESTRATOR_LOOP_ERROR", "orchestrator", error=str(exc))
            await asyncio.sleep(self._tick_s)
