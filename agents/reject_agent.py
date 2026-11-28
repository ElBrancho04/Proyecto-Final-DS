from typing import Any, Dict

from agents.math_agent import MATH_ADD_SPEC
from common.errors import Reject
from common.messages import RejectCode
from sdk.agent import BaseAgent


class RejectAgent(BaseAgent):
    """Servidor de math.add que rechaza siempre con OVERLOADED retryable.

    Se lanza bajo demanda y nunca forma parte del stack base: con MathAgent
    detenido, math.add queda atendido solo por este agente y toda solicitud
    recibe un rechazo explícito en lugar de un resultado.
    """

    def __init__(self, **kwargs: Any) -> None:
        super().__init__("reject", [MATH_ADD_SPEC], **kwargs)

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        raise Reject(
            RejectCode.OVERLOADED.value,
            "Sobrecarga permanente simulada en math.add",
            retryable=True,
        )