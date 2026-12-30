"""Interfaz del almacén de tareas que usa OrchestratorService.

El servicio no depende de un store concreto sino de este contrato: lecturas
síncronas y escrituras asíncronas. Las escrituras son async porque en la
Fase 2 cada una se replica en el standby antes de confirmarse; el store local
las implementa como corrutinas que terminan de inmediato.
"""
from typing import Any, Dict, List, Optional, Protocol

from common.replication import ReplicatedNode
from orchestrator.store import OrchestratorStore


class TaskStore(Protocol):
    """Contrato mínimo entre OrchestratorService y su persistencia."""

    db_path: str

    def get_task(self, task_id: str) -> Dict[str, Any]: ...

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]: ...

    async def create_task_with_steps(
        self,
        steps_spec: List[Dict[str, Any]],
        input_data: Optional[Dict[str, Any]] = None,
        flow_id: Optional[str] = None,
        task_id: Optional[str] = None,
    ) -> Dict[str, Any]: ...

    async def update_task_state(self, task_id: str, new_state: str, **changes: Any) -> Dict[str, Any]: ...

    async def update_step(self, step_id: str, **changes: Any) -> Dict[str, Any]: ...

    async def append_event(
        self, task_id: str, event_type: str, payload: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]: ...


class LocalTaskStore:
    """TaskStore sobre un OrchestratorStore local, sin replicación.

    Es la implementación por defecto del servicio (Fase 1 y tests unitarios).
    """

    def __init__(self, store: OrchestratorStore) -> None:
        self._store = store

    @property
    def db_path(self) -> str:
        return self._store.db_path

    @property
    def local(self) -> OrchestratorStore:
        """Store SQLite subyacente, para inspección directa en tests."""
        return self._store

    def get_task(self, task_id: str) -> Dict[str, Any]:
        return self._store.get_task(task_id)

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        return self._store.list_tasks(state=state)

    async def create_task_with_steps(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return self._store.create_task_with_steps(*args, **kwargs)

    async def update_task_state(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return self._store.update_task_state(*args, **kwargs)

    async def update_step(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return self._store.update_step(*args, **kwargs)

    async def append_event(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return self._store.append_event(*args, **kwargs)


class ReplicatedTaskStore:
    """TaskStore que replica cada escritura al standby antes de confirmarla."""

    def __init__(self, local: OrchestratorStore, node: ReplicatedNode) -> None:
        self._local = local
        self._node = node

    @property
    def db_path(self) -> str:
        return self._local.db_path

    @property
    def local(self) -> OrchestratorStore:
        """Store SQLite subyacente, para inspección directa en tests."""
        return self._local

    def get_task(self, task_id: str) -> Dict[str, Any]:
        return self._local.get_task(task_id)

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        return self._local.list_tasks(state=state)

    async def create_task_with_steps(
        self,
        steps_spec: List[Dict[str, Any]],
        input_data: Optional[Dict[str, Any]] = None,
        flow_id: Optional[str] = None,
        task_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        return await self._node.apply_mutation(
            "create_task", [steps_spec, input_data, flow_id, task_id]
        )

    async def update_task_state(
        self, task_id: str, new_state: str, **changes: Any
    ) -> Dict[str, Any]:
        return await self._node.apply_mutation(
            "update_task_state", [task_id, new_state, changes]
        )

    async def update_step(self, step_id: str, **changes: Any) -> Dict[str, Any]:
        return await self._node.apply_mutation("update_step", [step_id, changes])

    async def append_event(
        self, task_id: str, event_type: str, payload: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        return await self._node.apply_mutation(
            "append_event", [task_id, event_type, payload]
        )
