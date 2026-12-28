import os
import sqlite3
from typing import Any, Dict, List, Optional

from common.errors import PlatformError

STATUS_ACTIVE = "active"
STATUS_DEACTIVATED = "deactivated"


class IdentityStore:
    """Persistencia en SQLite de las identidades de agentes (tabla agents)."""

    def __init__(self, db_path: str = "data/identity.db") -> None:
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
        conn = self._get_connection()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS agents (
                    agent_id TEXT PRIMARY KEY,
                    name TEXT,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

    @staticmethod
    def _row_to_agent(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "agent_id": row["agent_id"],
            "name": row["name"],
            "status": row["status"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def insert_row(self, row: Dict[str, Any]) -> None:
        """Inserta una fila precomputada de identidad."""
        conn = self._get_connection()
        try:
            conn.execute(
                """
                INSERT INTO agents (agent_id, name, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    row["agent_id"],
                    row["name"],
                    row["status"],
                    row["created_at"],
                    row["updated_at"],
                ),
            )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()

    def get_agent(self, agent_id: str) -> Optional[Dict[str, Any]]:
        """Devuelve la identidad, o None si no existe."""
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,))
            row = cur.fetchone()
        finally:
            if self._persistent_conn is None:
                conn.close()
        return self._row_to_agent(row) if row else None

    def list_agents(self) -> List[Dict[str, Any]]:
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("SELECT * FROM agents ORDER BY created_at ASC, rowid ASC")
            rows = cur.fetchall()
        finally:
            if self._persistent_conn is None:
                conn.close()
        return [self._row_to_agent(r) for r in rows]

    def set_status_row(self, agent_id: str, status: str, updated_at: str) -> bool:
        """Cambia el estado con updated_at precomputado; False si el agente no existe."""
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute(
                "UPDATE agents SET status = ?, updated_at = ? WHERE agent_id = ?",
                (status, updated_at, agent_id),
            )
            conn.commit()
            return cur.rowcount > 0
        finally:
            if self._persistent_conn is None:
                conn.close()

    def apply_transition(self, transition: Dict[str, Any]) -> None:
        """Aplica una transición de replicación a nivel de fila."""
        op = transition.get("op") if isinstance(transition, dict) else None
        if op == "insert_row":
            self.insert_row(transition["row"])
        elif op == "set_status":
            self.set_status_row(
                transition["agent_id"],
                transition["status"],
                transition["updated_at"],
            )
        else:
            raise PlatformError(
                "INVALID_PAYLOAD", f"Operación de transición desconocida: {op}"
            )

    def snapshot(self) -> Dict[str, Any]:
        """Retorna todas las filas de identidad como snapshot serializable."""
        return {"agents": self.list_agents()}

    def restore_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """Reemplaza el contenido de la tabla con las filas del snapshot."""
        agents = snapshot.get("agents", [])
        conn = self._get_connection()
        try:
            cur = conn.cursor()
            cur.execute("DELETE FROM agents")
            cur.executemany(
                """
                INSERT INTO agents (agent_id, name, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    (
                        row["agent_id"],
                        row["name"],
                        row["status"],
                        row["created_at"],
                        row["updated_at"],
                    )
                    for row in agents
                ],
            )
            conn.commit()
        finally:
            if self._persistent_conn is None:
                conn.close()