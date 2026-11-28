from typing import Any, Dict

from common.errors import Reject
from common.messages import RejectCode
from common.models import CapabilitySpec
from sdk.agent import BaseAgent

_NUMBER_INPUT_SCHEMA = {
    "type": "object",
    "properties": {"a": {"type": "number"}, "b": {"type": "number"}},
    "required": ["a", "b"],
}

_RESULT_OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"result": {"type": "number"}},
    "required": ["result"],
}

MATH_ADD_SPEC = CapabilitySpec(
    capability_id="math.add",
    name="Add numbers",
    description="Suma dos números",
    inputs=_NUMBER_INPUT_SCHEMA,
    outputs=_RESULT_OUTPUT_SCHEMA,
    tags=["math"],
)

MATH_SUB_SPEC = CapabilitySpec(
    capability_id="math.sub",
    name="Subtract numbers",
    description="Resta dos números",
    inputs=_NUMBER_INPUT_SCHEMA,
    outputs=_RESULT_OUTPUT_SCHEMA,
    tags=["math"],
)


class MathAgent(BaseAgent):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__("math", [MATH_ADD_SPEC, MATH_SUB_SPEC], **kwargs)

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        a = self._number(payload, "a")
        b = self._number(payload, "b")
        if capability_id == "math.add":
            return {"result": a + b}
        if capability_id == "math.sub":
            return {"result": a - b}
        raise Reject(RejectCode.NOT_COMPETENT.value, f"Capacidad '{capability_id}' no pertenece a este agente")

    @staticmethod
    def _number(payload: Dict[str, Any], key: str) -> float:
        value = payload.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise Reject(RejectCode.VALIDATION_ERROR.value, f"El campo '{key}' debe ser numérico")
        return value