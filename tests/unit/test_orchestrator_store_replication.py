"""Replicación del store del orquestador: filas, transiciones y snapshot."""
import pytest

from common.errors import PlatformError
from orchestrator.store import OrchestratorStore


def _make_pair(tmp_path):
    primary = OrchestratorStore(db_path=str(tmp_path / "orchestrator-1.db"))
    standby = OrchestratorStore(db_path=str(tmp_path / "orchestrator-2.db"))
    return primary, standby


def _sample_task(store):
    return store.create_task_with_steps(
        steps_spec=[{"capability_id": "echo.say"}, {"capability_id": "math.add"}],
        input_data={"text": "hola"},
        flow_id="flow-1",
    )


def test_put_task_transition_copies_task_steps_and_events(tmp_path):
    primary, standby = _make_pair(tmp_path)
    task = _sample_task(primary)

    standby.apply_transition({"op": "put_task", "rows": primary.export_task_rows(task["task_id"])})

    assert standby.get_task(task["task_id"]) == primary.get_task(task["task_id"])


def test_later_writes_replicate_without_duplicating_events(tmp_path):
    primary, standby = _make_pair(tmp_path)
    task = _sample_task(primary)
    task_id = task["task_id"]
    standby.apply_transition({"op": "put_task", "rows": primary.export_task_rows(task_id)})

    step_id = task["steps"][0]["step_id"]
    primary.update_step(step_id, state="RUNNING", attempt=1, event_type="STEP_STARTED")
    primary.update_task_state(task_id, "RUNNING", event_type="TASK_RUNNING")
    standby.apply_transition({"op": "put_task", "rows": primary.export_task_rows(task_id)})
    # Aplicar dos veces la misma transición no cambia nada (idempotente).
    standby.apply_transition({"op": "put_task", "rows": primary.export_task_rows(task_id)})

    replica = standby.get_task(task_id)
    assert replica == primary.get_task(task_id)
    assert [e["type"] for e in replica["task_events"]] == [
        "TASK_CREATED",
        "STEP_STARTED",
        "TASK_RUNNING",
    ]


def test_snapshot_restore_replaces_previous_content(tmp_path):
    primary, standby = _make_pair(tmp_path)
    first = _sample_task(primary)
    second = _sample_task(primary)
    stale = _sample_task(standby)  # contenido viejo que el snapshot debe borrar

    standby.restore_snapshot(primary.snapshot())

    assert [t["task_id"] for t in standby.list_tasks()] == [first["task_id"], second["task_id"]]
    with pytest.raises(PlatformError):
        standby.get_task(stale["task_id"])


def test_noop_and_unknown_transitions(tmp_path):
    _, standby = _make_pair(tmp_path)
    standby.apply_transition({"op": "noop"})
    assert standby.list_tasks() == []
    with pytest.raises(PlatformError) as exc:
        standby.apply_transition({"op": "nope"})
    assert exc.value.code == "INVALID_PAYLOAD"
