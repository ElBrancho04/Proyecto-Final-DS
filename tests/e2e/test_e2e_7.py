import pytest

from sdk.platform_client import PlatformClient


@pytest.mark.asyncio
async def test_multi_step_workflow_completes_with_history():
    """F0: el flujo echo.text -> math.add -> math.mul completa con historial ordenado."""
    client = PlatformClient()
    task_id = await client.create_task(
        workflow="workflow.echo_math",
        input_data={"text": "hola", "a": 2, "b": 5, "k": 3},
    )

    task = await client.wait_task(task_id, timeout_s=60)

    assert task["state"] == "COMPLETED"
    assert task["task_id"] == task_id
    assert task["output"] == {"result": 21}
    assert [step["capability_id"] for step in task["steps"]] == [
        "echo.text",
        "math.add",
        "math.mul",
    ]
    assert all(step["state"] == "DONE" for step in task["steps"])

    assert [e["type"] for e in task["task_events"]] == [
        "TASK_CREATED",
        "STEP_STARTED",
        "STEP_DONE",
        "STEP_STARTED",
        "STEP_DONE",
        "STEP_STARTED",
        "STEP_DONE",
        "TASK_COMPLETED",
    ]

    for step in task["steps"]:
        assert step["idempotency_key"] == f"{task_id}:{step['step_id']}"