"""Matrix-aware session management.

Extends the base session concept with transport tagging. A Matrix session
is NEVER the same as a Telegram session — they live in separate namespaces
even if they share the same SQLite file.

Transport tag format: "matrix:<room_id>" — ensures Claude sessions
started from Matrix can't be accidentally resumed from Telegram and vice versa.
"""
from __future__ import annotations

import logging
import sqlite3
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

log = logging.getLogger(__name__)

TRANSPORT = "matrix"


@dataclass
class Session:
    room_id: str
    crew_name: str          # "milo" — which bot is this session for
    claude_session_id: str
    created_at: float
    last_active_at: float
    message_count: int = 0
    name: str = "default"
    model: str = "claude"
    is_active: bool = True
    transport: str = TRANSPORT


_CREATE_TABLE = """\
CREATE TABLE IF NOT EXISTS matrix_sessions (
    name              TEXT    PRIMARY KEY,
    claude_session_id TEXT    NOT NULL,
    model             TEXT    NOT NULL DEFAULT 'claude',
    is_active         INTEGER NOT NULL DEFAULT 1,
    created_at        REAL    NOT NULL,
    last_active_at    REAL    NOT NULL,
    message_count     INTEGER NOT NULL DEFAULT 0,
    crew_name         TEXT    NOT NULL DEFAULT 'milo',
    room_id           TEXT,
    transport         TEXT    NOT NULL DEFAULT 'matrix'
)
"""


class SessionManager:
    """Manages Claude sessions for the Matrix transport.

    Separate table from Telegram sessions — no cross-contamination.
    """

    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = db_path
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(_CREATE_TABLE)
        self._conn.commit()

    def get_active(self, crew_name: str) -> Session | None:
        row = self._conn.execute(
            "SELECT * FROM matrix_sessions WHERE is_active = 1 AND crew_name = ? AND transport = ?",
            (crew_name, TRANSPORT),
        ).fetchone()
        return self._row_to_session(row) if row else None

    def get_by_name(self, crew_name: str, name: str) -> Session | None:
        row = self._conn.execute(
            "SELECT * FROM matrix_sessions WHERE name = ? AND crew_name = ? AND transport = ?",
            (name, crew_name, TRANSPORT),
        ).fetchone()
        return self._row_to_session(row) if row else None

    def list_sessions(self, crew_name: str) -> list[Session]:
        rows = self._conn.execute(
            "SELECT * FROM matrix_sessions WHERE crew_name = ? AND transport = ? ORDER BY last_active_at DESC",
            (crew_name, TRANSPORT),
        ).fetchall()
        return [self._row_to_session(r) for r in rows]

    def create(self, room_id: str, crew_name: str, name: str = "default", model: str = "opus") -> Session:
        now = time.time()

        # Generate collision-free UUID (Claude CLI matches on first 8 chars)
        for attempt in range(10):
            session_id = str(uuid.uuid4())
            prefix = session_id[:8]
            existing = self._conn.execute(
                "SELECT claude_session_id FROM matrix_sessions WHERE substr(claude_session_id, 1, 8) = ?",
                (prefix,)
            ).fetchone()
            if not existing:
                break
            if attempt == 9:
                log.warning("Failed to generate unique session ID after 10 attempts")

        log.info("creating matrix session %s for %s (id=%s)", name, crew_name, session_id[:8])

        # Deactivate other sessions for this crew member
        self._conn.execute(
            "UPDATE matrix_sessions SET is_active = 0 WHERE crew_name = ? AND transport = ?",
            (crew_name, TRANSPORT),
        )
        self._conn.execute(
            "INSERT OR REPLACE INTO matrix_sessions "
            "(name, claude_session_id, model, is_active, created_at, last_active_at, message_count, crew_name, room_id, transport) "
            "VALUES (?, ?, ?, 1, ?, ?, 0, ?, ?, ?)",
            (name, session_id, model, now, now, crew_name, room_id, TRANSPORT),
        )
        self._conn.commit()

        return Session(
            room_id=room_id,
            crew_name=crew_name,
            claude_session_id=session_id,
            created_at=now,
            last_active_at=now,
            name=name,
            model=model,
            is_active=True,
            transport=TRANSPORT,
        )

    def switch(self, crew_name: str, name: str) -> Session | None:
        session = self.get_by_name(crew_name, name)
        if session is None:
            return None
        self._conn.execute(
            "UPDATE matrix_sessions SET is_active = 0 WHERE crew_name = ? AND transport = ?",
            (crew_name, TRANSPORT),
        )
        self._conn.execute(
            "UPDATE matrix_sessions SET is_active = 1 WHERE name = ? AND crew_name = ? AND transport = ?",
            (name, crew_name, TRANSPORT),
        )
        self._conn.commit()
        session.is_active = True
        return session

    def touch(self, session: Session) -> None:
        session.last_active_at = time.time()
        session.message_count += 1
        self._conn.execute(
            "UPDATE matrix_sessions SET last_active_at = ?, message_count = ? WHERE name = ? AND transport = ?",
            (session.last_active_at, session.message_count, session.name, TRANSPORT),
        )
        self._conn.commit()

    def rotate(self, room_id: str, crew_name: str, name: str = "default", model: str = "opus") -> Session:
        return self.create(room_id, crew_name, name, model)

    def set_model(self, crew_name: str, name: str, model: str) -> None:
        log.info("matrix session %s/%s: model -> %s", crew_name, name, model)
        self._conn.execute(
            "UPDATE matrix_sessions SET model = ? WHERE name = ? AND crew_name = ? AND transport = ?",
            (model, name, crew_name, TRANSPORT),
        )
        self._conn.commit()

    def update_session_id(self, session: Session, new_id: str) -> None:
        log.info("matrix session %s: claude_session_id %s -> %s", session.name, session.claude_session_id[:8], new_id[:8])
        session.claude_session_id = new_id
        self._conn.execute(
            "UPDATE matrix_sessions SET claude_session_id = ? WHERE name = ? AND transport = ?",
            (new_id, session.name, TRANSPORT),
        )
        self._conn.commit()

    def is_stale(self, session: Session, inactivity_hours: float = 4.0) -> bool:
        return (time.time() - session.last_active_at) / 3600 > inactivity_hours

    @staticmethod
    def _row_to_session(row) -> Session:
        return Session(
            room_id=row["room_id"] or "",
            crew_name=row["crew_name"],
            claude_session_id=row["claude_session_id"],
            created_at=row["created_at"],
            last_active_at=row["last_active_at"],
            message_count=row["message_count"],
            name=row["name"],
            model=row["model"],
            is_active=bool(row["is_active"]),
            transport=row["transport"],
        )
