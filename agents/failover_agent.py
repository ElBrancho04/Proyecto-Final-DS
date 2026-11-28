import asyncio
import os
from typing import Any, Dict, Optional

from agents.math_agent import NUMBER_INPUT_SCHEMA, RESULT_OUTPUT_SCHEMA, require_number
from common.errors import Reject
from common.logging import log_event
from common.models import CapabilitySpec
from sdk.agent import BaseAgent

MATH_MUL_SPEC = CapabilitySpec(
    capability_id="math.mul",
    name="Multiply numbers",
    description="Multiplica dos números",
    inputs=NUMBER_INPUT_SCHEMA,
    outputs=RESULT_OUTPUT_SCHEMA,
    tags=["math"],
)


class FailoverAgent(BaseAgent):
    """Servidor de math.mul que puede simular su propia caída.

    Con die_after, el proceso termina de forma abrupta (os._exit) tras ese tiempo:
    sin withdraw ni parada elegante, igual que un crash real. El agente del stack
    base se lanza con die_after=None y no muere nunca.
    """

    def __init__(self, die_after: Optional[float] = None, **kwargs: Any) -> None:
        super().__init__("failover", [MATH_MUL_SPEC], **kwargs)
        self.die_after = die_after
        self._die_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        await super().start()
        if self.die_after is not None and self._die_task is None:
            self._die_task = asyncio.create_task(self._die_later())

    async def stop(self) -> None:
        if self._die_task is not None:
            self._die_task.cancel()
            try:
                await self._die_task
            except asyncio.CancelledError:
                pass
            self._die_task = None
        await super().stop()

    async def handle(self, capability_id: str, payload: Dict[str, Any], envelope: Dict[str, Any]) -> Dict[str, Any]:
        a = require_number(payload, "a")
        b = require_number(payload, "b")
        return {"result": a * b}

    async def _die_later(self) -> None:
        await asyncio.sleep(self.die_after)
        log_event(
            "AGENT_DYING",
            self.agent_type,
            correlation_id=self.agent_id,
            agent_id=self.agent_id,
            die_after=self.die_after,
        )
        os._exit(1)