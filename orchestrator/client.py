import asyncio
from typing import Any, Dict, List, Optional

from common import ray_support
from common.errors import PlatformError
from common.transport import FailoverRpcClient
from orchestrator.state_machine import TERMINAL_TASK_STATES


class OrchestratorClient:
    """Cliente del actor Orchestrator: expone las operaciones del contrato sin exponer Ray."""

    def __init__(self, actor_name: str = "orchestrator"):
        self.actor_name = actor_name

    async def create_task(
        self,
        steps: Optional[List[Dict[str, Any]]] = None,
        workflow: Optional[str] = None,
        input_data: Optional[Dict[str, Any]] = None,
        flow_id: Optional[str] = None,
    ) -> str:
        return await ray_support.call_async(
            self.actor_name, "create_task", steps=steps, workflow=workflow, input_data=input_data, flow_id=flow_id
        )

    async def get_task(self, task_id: str) -> Dict[str, Any]:
        return await ray_support.call_async(self.actor_name, "get_task", task_id)

    async def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        return await ray_support.call_async(self.actor_name, "list_tasks", state=state)

    async def cancel_task(self, task_id: str) -> None:
        await ray_support.call_async(self.actor_name, "cancel_task", task_id)

    async def health(self) -> Dict[str, Any]:
        return await ray_support.call_async(self.actor_name, "health")


class NativeOrchestratorClient:
    """Cliente nativo del orquestador con failover entre réplicas."""

    def __init__(
        self,
        addresses: Optional[list[tuple[str, int]]] = None,
        *,
        timeout_s: float = 10.0,
    ) -> None:
        if addresses is None:
            from common import topology

            addresses = topology.addresses(topology.ROLE_ORCHESTRATOR)
        self._client = FailoverRpcClient(addresses, timeout_s=timeout_s)

    async def create_task(
        self,
        steps: Optional[List[Dict[str, Any]]] = None,
        workflow: Optional[str] = None,
        input_data: Optional[Dict[str, Any]] = None,
        flow_id: Optional[str] = None,
    ) -> str:
        return await self._client.call(
            "create_task", steps, workflow, input_data, flow_id
        )

    async def get_task(self, task_id: str) -> Dict[str, Any]:
        return await self._client.call("get_task", task_id)

    async def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        return await self._client.call("list_tasks", state)

    async def cancel_task(self, task_id: str) -> None:
        await self._client.call("cancel_task", task_id)

    async def wait_task(
        self,
        task_id: str,
        timeout_s: float = 60.0,
        poll_interval_s: float = 0.25,
    ) -> Dict[str, Any]:
        """Sondea la tarea hasta un estado terminal o hasta agotar el timeout."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        last_state = "desconocido"
        while True:
            task = await self.get_task(task_id)
            last_state = task.get("state", last_state)
            if last_state in TERMINAL_TASK_STATES:
                return task
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise PlatformError(
                    "REQUEST_TIMEOUT",
                    f"Tarea '{task_id}' no terminó en {timeout_s}s; último estado: {last_state}",
                )
            await asyncio.sleep(min(poll_interval_s, remaining))

    async def health(self) -> Dict[str, Any]:
        return await self._client.call("health")

    async def close(self) -> None:
        """Cierra las conexiones RPC del cliente."""
        await self._client.close()
