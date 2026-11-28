import asyncio

import pytest

from agents.workflow_agent import WorkflowAgent
from common.errors import PlatformError
from common.messages import RejectCode
from runtime import launch_agents
from sdk.messaging import MessageBus
from sdk.platform_client import PlatformClient
from tests.fakes import FakeBroker, FakeIdentity, FakeRegistry, InMemoryAsyncBroker


class FakeWorkflowOrchestrator:
    """Orquestador simulado: completa al instante con el resultado del workflow,
    termina en FAILED, o nunca alcanza estado terminal según final_state."""

    def __init__(self, final_state: str = "COMPLETED") -> None:
        self.created = []
        self.final_state = final_state

    async def create_task(self, steps=None, workflow=None, input_data=None, flow_id=None) -> str:
        task_id = f"task-{len(self.created) + 1}"
        self.created.append({"workflow": workflow, "input_data": input_data})
        return task_id

    async def get_task(self, task_id: str) -> dict:
        input_data = self.created[int(task_id.split("-")[1]) - 1]["input_data"]
        if self.final_state == "COMPLETED":
            return {
                "task_id": task_id,
                "state": "COMPLETED",
                "output": {"result": (input_data["a"] + input_data["b"]) * input_data["k"]},
                "steps": [],
                "task_events": [],
            }
        if self.final_state == "FAILED":
            return {
                "task_id": task_id,
                "state": "FAILED",
                "output": None,
                "steps": [{"error": {"error": "paso en falla", "attempt": 1}}],
                "task_events": [],
            }
        return {"task_id": task_id, "state": "RUNNING", "output": None, "steps": [], "task_events": []}


def make_agent(tmp_path, orchestrator, wait_timeout_s=2.0):
    return WorkflowAgent(
        wait_timeout_s=wait_timeout_s,
        orchestrator=orchestrator,
        identity=FakeIdentity(),
        registry=FakeRegistry(),
        broker=FakeBroker(),
        identity_file=str(tmp_path / "workflow.json"),
    )


def make_caller(broker):
    caller = MessageBus("caller", broker)
    caller.POLL_INTERVAL_S = 0.01
    return caller


def speed_up(agent):
    agent._bus.POLL_INTERVAL_S = 0.01


@pytest.mark.asyncio
async def test_completed_workflow_returns_output(tmp_path):
    orchestrator = FakeWorkflowOrchestrator(final_state="COMPLETED")
    agent = make_agent(tmp_path, orchestrator)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request(
            "workflow.echo_math", {"text": "hola", "a": 2, "b": 5, "k": 3}, timeout_s=3
        )
        assert reply["type"] == "response"
        assert reply["payload"] == {"result": 21}
        assert len(orchestrator.created) == 1
        assert orchestrator.created[0]["workflow"] == "workflow.echo_math"
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_failed_task_rejects_without_retries(tmp_path):
    orchestrator = FakeWorkflowOrchestrator(final_state="FAILED")
    agent = make_agent(tmp_path, orchestrator)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request(
            "workflow.echo_math", {"text": "hola", "a": 2, "b": 5, "k": 3}, timeout_s=3
        )
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == RejectCode.INTERNAL_ERROR.value
        assert reply["payload"]["retryable"] is False
        assert "paso en falla" in reply["payload"]["details"]
        assert len(orchestrator.created) == 1
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_wait_timeout_rejects_retryable(tmp_path):
    orchestrator = FakeWorkflowOrchestrator(final_state="RUNNING")
    agent = make_agent(tmp_path, orchestrator, wait_timeout_s=0.1)
    await agent.start()
    speed_up(agent)
    caller = make_caller(agent._broker)
    caller.RETRY_BACKOFFS_S = (0.01, 0.01, 0.01)
    try:
        reply = await caller.send_request(
            "workflow.echo_math", {"text": "hola", "a": 2, "b": 5, "k": 3}, timeout_s=3
        )
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == RejectCode.TIMEOUT.value
        assert reply["payload"]["retryable"] is True
        # Límite conocido: cada reintento del bus recrea la tarea (create_task no es idempotente)
        assert len(orchestrator.created) == 4
    finally:
        await agent.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [{"a": 2, "b": 5, "k": 3}, {"text": 4, "a": 2, "b": 5, "k": 3}, {"text": "hola", "a": "x", "b": 5, "k": 3}])
async def test_invalid_input_does_not_create_task(tmp_path, payload):
    orchestrator = FakeWorkflowOrchestrator()
    agent = make_agent(tmp_path, orchestrator)
    await agent.start()
    speed_up(agent)
    try:
        reply = await make_caller(agent._broker).send_request("workflow.echo_math", payload, timeout_s=2)
        assert reply["type"] == "reject"
        assert reply["payload"]["code"] == RejectCode.VALIDATION_ERROR.value
        assert orchestrator.created == []
    finally:
        await agent.stop()


@pytest.mark.asyncio
async def test_real_workflow_completes_on_cluster():
    # Cadena vertical completa: workflow-base -> orquestador real -> echo/math/failover base
    client = PlatformClient()
    reply = await client.request(
        "workflow.echo_math", {"text": "hola", "a": 2, "b": 5, "k": 3}, timeout_s=30
    )
    assert reply["type"] == "response"
    assert reply["payload"] == {"result": 21}