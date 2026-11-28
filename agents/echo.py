from typing import Any, Dict

from common.models import CapabilitySpec
from sdk.agent import BaseAgent

ECHO_TEXT_SPEC = CapabilitySpec(
    capability_id="echo.text",
    name="Echo text",
    version="1.0.0",
    description="Devuelve el mismo texto recibido",
    inputs={
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
    outputs={
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
    tags=["text"],
)


class EchoAgent(BaseAgent):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__("echo", [ECHO_TEXT_SPEC], **kwargs)

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        return {"text": payload.get("text")}