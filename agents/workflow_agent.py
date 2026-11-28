from typing import Any, Dict, Optional

from agents.math_agent import require_number
from common.errors import PlatformError, Reject
from common.messages import RejectCode
from common.models import CapabilitySpec
from orchestrator.state_machine import TaskState
from sdk.agent import BaseAgent
from sdk.platform_client import PlatformClient

WORKFLOW_ECHO_MATH_SPEC = CapabilitySpec(
    capability_id="workflow.echo_math",
    name="Echo-math workflow",
    description="Ejecuta el flujo echo.text -> math.add -> math.mul y devuelve el resultado",
    inputs={
        "type": "object",
        "properties": {
            "text": {"type": "string"},
            "a": {"type": "number"},
            "b": {"type": "number"},
            "k": {"type": "number"},
        },
        "required": ["text", "a", "b", "k"],
    },
    outputs={
        "type": "object",
        "properties": {"result": {"type": "number"}},
        "required": ["result"],
    },
    tags=["workflow"],
)


class WorkflowAgent(BaseAgent):
    """Sirve workflow.echo_math creando la tarea en el orquestador y esperando su resultado.

    Un request válido crea una tarea real; su ejecución (echo.text -> math.add ->
    math.mul) corre por el orquestador y los agentes que sirvan esas capacidades.
    """

    def __init__(self, wait_timeout_s: float = 60.0, orchestrator: Any = None, **kwargs: Any) -> None:
        super().__init__("workflow", [WORKFLOW_ECHO_MATH_SPEC], **kwargs)
        self.wait_timeout_s = wait_timeout_s
        self._platform = PlatformClient(orchestrator=orchestrator, broker=kwargs.get("broker"))

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        input_data = self._validated_input(payload)
        task_id = await self._platform.create_task(workflow="workflow.echo_math", input_data=input_data)

        try:
            task = await self._platform.wait_task(task_id, timeout_s=self.wait_timeout_s)
        except PlatformError as exc:
            if exc.code == "REQUEST_TIMEOUT":
                raise Reject(
                    RejectCode.TIMEOUT.value,
                    f"La tarea '{task_id}' no terminó en {self.wait_timeout_s:g}s",
                    retryable=True,
                ) from exc
            raise

        if task["state"] != TaskState.COMPLETED.value:
            details = f"La tarea '{task_id}' terminó {task['state']}"
            step_error = self._last_step_error(task)
            if step_error:
                details = f"{details}: {step_error}"
            raise Reject(RejectCode.INTERNAL_ERROR.value, details, retryable=False)
        return task.get("output") or {}

    @staticmethod
    def _validated_input(payload: Dict[str, Any]) -> Dict[str, Any]:
        """Valida y normaliza la entrada; un rechazo aquí evita crear tareas condenadas."""
        text = payload.get("text")
        if not isinstance(text, str):
            raise Reject(RejectCode.VALIDATION_ERROR.value, "El campo 'text' debe ser una cadena")
        return {
            "text": text,
            "a": require_number(payload, "a"),
            "b": require_number(payload, "b"),
            "k": require_number(payload, "k"),
        }

    @staticmethod
    def _last_step_error(task: Dict[str, Any]) -> Optional[str]:
        for step in reversed(task.get("steps", [])):
            error = step.get("error")
            if error:
                return error.get("error") if isinstance(error, dict) else str(error)
        return None