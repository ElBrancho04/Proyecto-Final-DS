import json
import os
import sqlite3
from typing import Any, Dict, List, Optional, Tuple

from common.errors import PlatformError
from common.ids import new_id, now_iso
from orchestrator.state_machine import StepState, TaskState


class OrchestratorStore:
    """Persistencia en SQLite para tareas, pasos y eventos append-only del Orquestador."""

    def __init__(self, db_path: str = "data/orchestrator.db") -> None:
        self.db_path = db_path
        if db_path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._persistent_conn: Optional[sqlite3.Connection] = None
        if db_path == ":memory:":
            self._persistent_conn = sqlite3.connect(":memory:", check_same_thread=False)
            self._persistent_conn.row_factory = sqlite3.Row
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        if self._persistent_conn is not None:
            return self._persistent_conn
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        """Crea las tablas tasks, task_steps y task_events si no existen."""
        conn = self._get_connection()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    flow_id TEXT,
                    state TEXT NOT NULL,
                    input_json TEXT NOT NULL,
                    output_json TEXT,
                    error_json TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS task_steps (
                    step_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    step_index INTEGER NOT NULL,
                    capability_id TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    idempotency_key TEXT NOT NULL,
                    input_json TEXT NOT NULL,
                    input_map_json TEXT,
                    output_json TEXT,
                    error_json TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    FOREIGN KEY (task_id) REFERENCES tasks(task_id) ON DELETE CASCADE
                )
                """
            )
            step_columns = [r["name"] for r in conn.execute("PRAGMA table_info(task_steps)").fetchall()]
            if "input_map_json" not in step_columns:
                conn.execute("ALTER TABLE task_steps ADD COLUMN input_map_json TEXT")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS task_events (
                    event_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (task_id) REFERENCES tasks(task_id) ON DELETE CASCADE
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_tasks_state ON tasks(state);"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_steps_task_idx ON task_steps(task_id, step_index);"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_events_task_created ON task_events(task_id, created_at);"
            )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

    @staticmethod
    def _decode_json(raw: Optional[str], default: Any) -> Any:
        if raw is None:
            return default
        return json.loads(raw)

    @staticmethod
    def _encode_json(value: Any) -> Optional[str]:
        if value is None:
            return None
        return json.dumps(value)

    def _row_to_task_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "task_id": row["task_id"],
            "flow_id": row["flow_id"],
            "state": row["state"],
            "input": self._decode_json(row["input_json"], {}),
            "output": self._decode_json(row["output_json"], None),
            "error": self._decode_json(row["error_json"], None),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _row_to_step_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "step_id": row["step_id"],
            "task_id": row["task_id"],
            "step_index": row["step_index"],
            "capability_id": row["capability_id"],
            "state": row["state"],
            "attempt": row["attempt"],
            "idempotency_key": row["idempotency_key"],
            "input": self._decode_json(row["input_json"], {}),
            "input_map": self._decode_json(row["input_map_json"], None),
            "output": self._decode_json(row["output_json"], None),
            "error": self._decode_json(row["error_json"], None),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _row_to_event_dict(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "event_id": row["event_id"],
            "task_id": row["task_id"],
            "type": row["type"],
            "payload": self._decode_json(row["payload_json"], {}),
            "created_at": row["created_at"],
        }

    def append_event(
        self,
        task_id: str,
        event_type: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Inserta un evento en task_events (historial append-only)."""
        event_id = new_id()
        created_at = now_iso()
        event_payload = payload if payload is not None else {}

        conn = self._get_connection()
        try:
            conn.execute(
                """
                INSERT INTO task_events (event_id, task_id, type, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (event_id, task_id, event_type, json.dumps(event_payload), created_at),
            )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

        return {
            "event_id": event_id,
            "task_id": task_id,
            "type": event_type,
            "payload": event_payload,
            "created_at": created_at,
        }

    def create_task_with_steps(
        self,
        steps_spec: List[Dict[str, Any]],
        input_data: Optional[Dict[str, Any]] = None,
        flow_id: Optional[str] = None,
        task_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Crea una tarea en estado CREATED junto con sus pasos en PENDING y registra TASK_CREATED."""
        resolved_task_id = task_id or new_id()
        now = now_iso()
        task_input = input_data if input_data is not None else {}
        initial_state = TaskState.CREATED.value

        conn = self._get_connection()
        try:
            conn.execute(
                """
                INSERT INTO tasks (task_id, flow_id, state, input_json, output_json, error_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, NULL, NULL, ?, ?)
                """,
                (
                    resolved_task_id,
                    flow_id,
                    initial_state,
                    json.dumps(task_input),
                    now,
                    now,
                ),
            )

            for idx, spec in enumerate(steps_spec):
                step_id = spec.get("step_id") or f"step-{idx + 1}-{new_id()[:8]}"
                capability_id = spec["capability_id"]
                step_input = spec.get("input", task_input if idx == 0 else {})
                idem_key = spec.get("idempotency_key") or f"{resolved_task_id}:{step_id}"

                conn.execute(
                    """
                    INSERT INTO task_steps (
                        step_id, task_id, step_index, capability_id, state,
                        attempt, idempotency_key, input_json, input_map_json, output_json, error_json,
                        created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, NULL, NULL, ?, ?)
                    """,
                    (
                        step_id,
                        resolved_task_id,
                        idx,
                        capability_id,
                        StepState.PENDING.value,
                        idem_key,
                        json.dumps(step_input),
                        self._encode_json(spec.get("input_map")),
                        now,
                        now,
                    ),
                )

            conn.execute(
                """
                INSERT INTO task_events (event_id, task_id, type, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    new_id(),
                    resolved_task_id,
                    "TASK_CREATED",
                    json.dumps(
                        {
                            "flow_id": flow_id,
                            "steps_count": len(steps_spec),
                            "input": task_input,
                        }
                    ),
                    now,
                ),
            )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

        return self.get_task(resolved_task_id)

    def get_task(self, task_id: str) -> Dict[str, Any]:
        """Recupera una tarea con sus pasos ordenados y su historial task_events."""
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,))
            task_row = cur.fetchone()
            if not task_row:
                raise PlatformError("NOT_FOUND", f"Tarea '{task_id}' no encontrada")

            cur.execute(
                "SELECT * FROM task_steps WHERE task_id = ? ORDER BY step_index ASC",
                (task_id,),
            )
            step_rows = cur.fetchall()

            cur.execute(
                "SELECT * FROM task_events WHERE task_id = ? ORDER BY rowid ASC",
                (task_id,),
            )
            event_rows = cur.fetchall()
        finally:
            if self._persistent_conn is None:
                conn.close()

        task_dict = self._row_to_task_dict(task_row)
        task_dict["steps"] = [self._row_to_step_dict(r) for r in step_rows]
        task_dict["task_events"] = [self._row_to_event_dict(r) for r in event_rows]
        return task_dict

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        """Lista tareas (opcionalmente filtradas por estado), incluyendo pasos y eventos."""
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            if state:
                cur.execute(
                    "SELECT task_id FROM tasks WHERE state = ? ORDER BY created_at ASC, rowid ASC",
                    (state,),
                )
            else:
                cur.execute("SELECT task_id FROM tasks ORDER BY created_at ASC, rowid ASC")
            task_ids = [r["task_id"] for r in cur.fetchall()]
        finally:
            if self._persistent_conn is None:
                conn.close()

        return [self.get_task(tid) for tid in task_ids]

    def update_task_state(
        self,
        task_id: str,
        new_state: str,
        *,
        output: Any = None,
        error: Any = None,
        event_type: Optional[str] = None,
        event_payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Persiste el nuevo estado de una tarea y registra un evento en task_events."""
        now = now_iso()
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("SELECT task_id FROM tasks WHERE task_id = ?", (task_id,))
            if not cur.fetchone():
                raise PlatformError("NOT_FOUND", f"Tarea '{task_id}' no encontrada")

            cur.execute(
                """
                UPDATE tasks
                SET state = ?,
                    output_json = COALESCE(?, output_json),
                    error_json = COALESCE(?, error_json),
                    updated_at = ?
                WHERE task_id = ?
                """,
                (
                    new_state,
                    self._encode_json(output),
                    self._encode_json(error),
                    now,
                    task_id,
                ),
            )

            if event_type:
                cur.execute(
                    """
                    INSERT INTO task_events (event_id, task_id, type, payload_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        new_id(),
                        task_id,
                        event_type,
                        json.dumps(event_payload if event_payload is not None else {"state": new_state}),
                        now,
                    ),
                )

            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

        return self.get_task(task_id)

    def update_step(
        self,
        step_id: str,
        *,
        state: Optional[str] = None,
        attempt: Optional[int] = None,
        input_data: Any = None,
        output: Any = None,
        error: Any = None,
        event_task_id: Optional[str] = None,
        event_type: Optional[str] = None,
        event_payload: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Actualiza campos de un paso y opcionalmente registra un evento en task_events."""
        now = now_iso()
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("SELECT task_id FROM task_steps WHERE step_id = ?", (step_id,))
            row = cur.fetchone()
            if not row:
                raise PlatformError("NOT_FOUND", f"Paso '{step_id}' no encontrado")
            resolved_task_id = event_task_id or row["task_id"]

            cur.execute(
                """
                UPDATE task_steps
                SET state = COALESCE(?, state),
                    attempt = COALESCE(?, attempt),
                    input_json = COALESCE(?, input_json),
                    output_json = COALESCE(?, output_json),
                    error_json = COALESCE(?, error_json),
                    updated_at = ?
                WHERE step_id = ?
                """,
                (
                    state,
                    attempt,
                    self._encode_json(input_data),
                    self._encode_json(output),
                    self._encode_json(error),
                    now,
                    step_id,
                ),
            )

            if event_type:
                cur.execute(
                    """
                    INSERT INTO task_events (event_id, task_id, type, payload_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        new_id(),
                        resolved_task_id,
                        event_type,
                        json.dumps(
                            event_payload
                            if event_payload is not None
                            else {"step_id": step_id, "state": state}
                        ),
                        now,
                    ),
                )

            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

        return self.get_task(resolved_task_id)

    # ------------------------------------------------------------------
    # Replicación primario-standby (Fase 2)
    #
    # El primario ejecuta cada escritura y envía al standby las filas
    # resultantes de la tarea afectada, ya calculadas (ids, timestamps).
    # El standby no recalcula nada: solo copia filas, así ambas réplicas
    # quedan idénticas aunque sus relojes difieran.
    # ------------------------------------------------------------------

    _TASK_COLUMNS = (
        "task_id", "flow_id", "state", "input_json", "output_json",
        "error_json", "created_at", "updated_at",
    )
    _STEP_COLUMNS = (
        "step_id", "task_id", "step_index", "capability_id", "state", "attempt",
        "idempotency_key", "input_json", "input_map_json", "output_json",
        "error_json", "created_at", "updated_at",
    )
    _EVENT_COLUMNS = ("event_id", "task_id", "type", "payload_json", "created_at")

    def export_task_rows(self, task_id: str) -> Dict[str, Any]:
        """Filas crudas de una tarea (tarea, pasos y eventos) listas para JSON."""
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,))
            task_row = cur.fetchone()
            if not task_row:
                raise PlatformError("NOT_FOUND", f"Tarea '{task_id}' no encontrada")
            cur.execute(
                "SELECT * FROM task_steps WHERE task_id = ? ORDER BY step_index ASC",
                (task_id,),
            )
            step_rows = cur.fetchall()
            cur.execute(
                "SELECT * FROM task_events WHERE task_id = ? ORDER BY rowid ASC",
                (task_id,),
            )
            event_rows = cur.fetchall()
        finally:
            if self._persistent_conn is None:
                conn.close()
        return {
            "task": {c: task_row[c] for c in self._TASK_COLUMNS},
            "steps": [{c: r[c] for c in self._STEP_COLUMNS} for r in step_rows],
            "events": [{c: r[c] for c in self._EVENT_COLUMNS} for r in event_rows],
        }

    @staticmethod
    def _upsert_sql(table: str, columns: tuple, key: str) -> str:
        cols = ", ".join(columns)
        marks = ", ".join("?" for _ in columns)
        updates = ", ".join(f"{c} = excluded.{c}" for c in columns if c != key)
        return (
            f"INSERT INTO {table} ({cols}) VALUES ({marks}) "
            f"ON CONFLICT({key}) DO UPDATE SET {updates}"
        )

    def import_task_rows(self, rows: Dict[str, Any]) -> None:
        """Aplica las filas de una tarea: upsert de tarea y pasos, alta de eventos nuevos.

        Los eventos son append-only: solo se insertan los que faltan y en el orden
        recibido, así el historial del standby queda en el mismo orden que el del
        primario.
        """
        conn = self._get_connection()
        try:
            task = rows["task"]
            conn.execute(
                self._upsert_sql("tasks", self._TASK_COLUMNS, "task_id"),
                tuple(task[c] for c in self._TASK_COLUMNS),
            )
            for step in rows.get("steps", []):
                conn.execute(
                    self._upsert_sql("task_steps", self._STEP_COLUMNS, "step_id"),
                    tuple(step[c] for c in self._STEP_COLUMNS),
                )
            event_cols = ", ".join(self._EVENT_COLUMNS)
            event_marks = ", ".join("?" for _ in self._EVENT_COLUMNS)
            for event in rows.get("events", []):
                conn.execute(
                    f"INSERT OR IGNORE INTO task_events ({event_cols}) VALUES ({event_marks})",
                    tuple(event[c] for c in self._EVENT_COLUMNS),
                )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

    def snapshot(self) -> Dict[str, Any]:
        """Estado completo del store, para reincorporar un standby desde cero."""
        conn = self._get_connection()
        try:
            task_ids = [
                r["task_id"]
                for r in conn.execute(
                    "SELECT task_id FROM tasks ORDER BY created_at ASC, rowid ASC"
                ).fetchall()
            ]
        finally:
            if self._persistent_conn is None:
                conn.close()
        return {"tasks": [self.export_task_rows(tid) for tid in task_ids]}

    def restore_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """Reemplaza todo el contenido local por el snapshot del primario."""
        conn = self._get_connection()
        try:
            conn.execute("DELETE FROM task_events")
            conn.execute("DELETE FROM task_steps")
            conn.execute("DELETE FROM tasks")
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()
        for rows in snapshot.get("tasks", []):
            self.import_task_rows(rows)

    _UPDATE_TASK_CHANGE_KEYS = frozenset(
        {"output", "error", "event_type", "event_payload"}
    )
    _UPDATE_STEP_CHANGE_KEYS = frozenset(
        {
            "state",
            "attempt",
            "input_data",
            "output",
            "error",
            "event_task_id",
            "event_type",
            "event_payload",
        }
    )

    def mutate(
        self, method: str, args: List[Any]
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Ejecuta una mutación local y retorna el resultado y su transición put_task."""
        if not isinstance(args, list):
            raise PlatformError("INVALID_PAYLOAD", "args debe ser una lista")

        def invalid(message: str) -> PlatformError:
            return PlatformError("INVALID_PAYLOAD", message)

        def is_optional_str(value: Any) -> bool:
            return value is None or isinstance(value, str)

        def put_task(task_id: str) -> Dict[str, Any]:
            return {"op": "put_task", "rows": self.export_task_rows(task_id)}

        if method == "create_task":
            if len(args) != 4:
                raise invalid(
                    "create_task requiere [steps_spec, input_data, flow_id, task_id]"
                )
            steps_spec, input_data, flow_id, task_id = args
            if (
                not isinstance(steps_spec, list)
                or not all(isinstance(step, dict) for step in steps_spec)
                or (input_data is not None and not isinstance(input_data, dict))
                or not is_optional_str(flow_id)
                or not is_optional_str(task_id)
            ):
                raise invalid("Argumentos inválidos para create_task")
            task = self.create_task_with_steps(
                steps_spec,
                input_data=input_data,
                flow_id=flow_id,
                task_id=task_id,
            )
            return task, put_task(task["task_id"])

        if method == "update_task_state":
            if len(args) != 3:
                raise invalid(
                    "update_task_state requiere [task_id, new_state, changes]"
                )
            task_id, new_state, changes = args
            if (
                not isinstance(task_id, str)
                or not isinstance(new_state, str)
                or not isinstance(changes, dict)
                or set(changes) - self._UPDATE_TASK_CHANGE_KEYS
            ):
                raise invalid("Argumentos inválidos para update_task_state")
            task = self.update_task_state(task_id, new_state, **changes)
            return task, put_task(task_id)

        if method == "update_step":
            if len(args) != 2:
                raise invalid("update_step requiere [step_id, changes]")
            step_id, changes = args
            if (
                not isinstance(step_id, str)
                or not isinstance(changes, dict)
                or set(changes) - self._UPDATE_STEP_CHANGE_KEYS
            ):
                raise invalid("Argumentos inválidos para update_step")
            task = self.update_step(step_id, **changes)
            return task, put_task(task["task_id"])

        if method == "append_event":
            if len(args) != 3:
                raise invalid("append_event requiere [task_id, event_type, payload]")
            task_id, event_type, payload = args
            if (
                not isinstance(task_id, str)
                or not isinstance(event_type, str)
                or (payload is not None and not isinstance(payload, dict))
            ):
                raise invalid("Argumentos inválidos para append_event")
            event = self.append_event(task_id, event_type, payload)
            return event, put_task(task_id)

        raise invalid(f"Mutación desconocida: '{method}'")

    def apply_transition(self, transition: Dict[str, Any]) -> None:
        """Aplica en el standby una transición recibida del primario."""
        op = transition.get("op")
        if op == "put_task":
            self.import_task_rows(transition["rows"])
        elif op == "noop":
            return
        else:
            raise PlatformError("INVALID_PAYLOAD", f"Transición desconocida: '{op}'")
