import asyncio
from typing import Any, Dict

from common.errors import Reject
from common.messages import RejectCode
from common.models import CapabilitySpec
from sdk.agent import BaseAgent

MAX_SLEEP_S = 30.0

IO_SLEEP_SPEC = CapabilitySpec(
    capability_id="io.sleep",
    name="Sleep",
    description="Espera el número de segundos indicado (0 a 30) y confirma",
    inputs={
        "type": "object",
        "properties": {"seconds": {"type": "number", "minimum": 0, "maximum": 30}},
        "required": ["seconds"],
    },
    outputs={
        "type": "object",
        "properties": {"slept": {"type": "number"}},
        "required": ["slept"],
    },
    tags=["io"],
)


class SlowAgent(BaseAgent):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__("slow", [IO_SLEEP_SPEC], **kwargs)

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        seconds = payload.get("seconds")
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
            raise Reject(RejectCode.VALIDATION_ERROR.value, "El campo 'seconds' debe ser numérico")
        if not 0 <= seconds <= MAX_SLEEP_S:
            raise Reject(RejectCode.VALIDATION_ERROR.value, f"'seconds' fuera de rango (0 a {MAX_SLEEP_S:g})")
        await asyncio.sleep(seconds)
        return {"slept": seconds}