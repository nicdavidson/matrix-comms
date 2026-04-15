"""Task queue for crew members.

Tasks are persisted in SQLite. Captain (or Milo) assigns tasks to crew via
Matrix commands. On spawn, crew reads their pending tasks and works through them.
Each task has a lifecycle: pending → running → done | failed.

Schema is intentionally simple — this is a crew work queue, not a CI/CD system.
"""
from __future__ import annotations

import logging
import sqlite3
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

log = logging.getLogger(__name__)

_CREATE_TABLE = """\
CREATE TABLE IF NOT EXISTS crew_tasks (
    id          TEXT PRIMARY KEY,
    crew        TEXT NOT NULL,
    title       TEXT NOT NULL,
    description TEXT,
    status      TEXT NOT NULL DEFAULT 'pending',
    created_at  REAL NOT NULL,
    started_at  REAL,
    done_at     REAL,
    created_by  TEXT NOT NULL DEFAULT 'captain',
    notes       TEXT
);
CREATE INDEX IF NOT EXISTS idx_crew_tasks_crew_status ON crew_tasks(crew, status);
"""


@dataclass
class Task:
    id: str
    crew: str
    title: str
    description: Optional[str]
    status: str          # pending | running | done | failed
    created_at: float
    started_at: Optional[float]
    done_at: Optional[float]
    created_by: str
    notes: Optional[str]

    def age_str(self) -> str:
        age = int(time.time() - self.created_at)
        if age < 60:
            return f"{age}s"
        if age < 3600:
            return f"{age // 60}m"
        return f"{age // 3600}h"

    def summary(self) -> str:
        """One-line summary for display."""
        status_icon = {"pending": "⏳", "running": "🔄", "done": "✅", "failed": "❌"}.get(self.status, "?")
        age = self.age_str()
        return f"{status_icon} `{self.id[:8]}` **{self.title}** _{age} old_"


class TaskQueue:
    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = db_path
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(_CREATE_TABLE)
        self._conn.commit()

    def assign(self, crew: str, title: str, description: str = "", created_by: str = "captain") -> Task:
        """Assign a new task to a crew member."""
        task_id = str(uuid.uuid4())
        now = time.time()
        self._conn.execute(
            "INSERT INTO crew_tasks (id, crew, title, description, status, created_at, created_by) "
            "VALUES (?, ?, ?, ?, 'pending', ?, ?)",
            (task_id, crew, title, description or None, now, created_by),
        )
        self._conn.commit()
        log.info("task assigned: %s → %s (%s)", crew, title, task_id[:8])
        return self._get(task_id)

    def pending(self, crew: str) -> list[Task]:
        """All pending tasks for a crew member, oldest first."""
        rows = self._conn.execute(
            "SELECT * FROM crew_tasks WHERE crew = ? AND status = 'pending' ORDER BY created_at ASC",
            (crew,),
        ).fetchall()
        return [self._row_to_task(r) for r in rows]

    def all_for_crew(self, crew: str, limit: int = 20) -> list[Task]:
        """Recent tasks for a crew member across all statuses."""
        rows = self._conn.execute(
            "SELECT * FROM crew_tasks WHERE crew = ? ORDER BY created_at DESC LIMIT ?",
            (crew, limit),
        ).fetchall()
        return [self._row_to_task(r) for r in rows]

    def get(self, task_id_prefix: str) -> Optional[Task]:
        """Fetch a task by ID or ID prefix (first 8 chars)."""
        row = self._conn.execute(
            "SELECT * FROM crew_tasks WHERE id = ? OR substr(id, 1, 8) = ?",
            (task_id_prefix, task_id_prefix[:8]),
        ).fetchone()
        return self._row_to_task(row) if row else None

    def start(self, task_id: str) -> None:
        """Mark a task as running."""
        self._conn.execute(
            "UPDATE crew_tasks SET status = 'running', started_at = ? WHERE id = ?",
            (time.time(), task_id),
        )
        self._conn.commit()

    def complete(self, task_id: str, notes: str = "") -> None:
        """Mark a task as done."""
        self._conn.execute(
            "UPDATE crew_tasks SET status = 'done', done_at = ?, notes = ? WHERE id = ?",
            (time.time(), notes or None, task_id),
        )
        self._conn.commit()
        log.info("task done: %s", task_id[:8])

    def fail(self, task_id: str, notes: str = "") -> None:
        """Mark a task as failed."""
        self._conn.execute(
            "UPDATE crew_tasks SET status = 'failed', done_at = ?, notes = ? WHERE id = ?",
            (time.time(), notes or None, task_id),
        )
        self._conn.commit()
        log.info("task failed: %s", task_id[:8])

    def cancel(self, task_id: str) -> bool:
        """Cancel a pending task. Returns False if task not found or not pending."""
        cur = self._conn.execute(
            "UPDATE crew_tasks SET status = 'failed', done_at = ?, notes = 'cancelled' "
            "WHERE (id = ? OR substr(id, 1, 8) = ?) AND status = 'pending'",
            (time.time(), task_id, task_id[:8]),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def _get(self, task_id: str) -> Task:
        row = self._conn.execute("SELECT * FROM crew_tasks WHERE id = ?", (task_id,)).fetchone()
        return self._row_to_task(row)

    @staticmethod
    def _row_to_task(row) -> Task:
        return Task(
            id=row["id"],
            crew=row["crew"],
            title=row["title"],
            description=row["description"],
            status=row["status"],
            created_at=row["created_at"],
            started_at=row["started_at"],
            done_at=row["done_at"],
            created_by=row["created_by"],
            notes=row["notes"],
        )
