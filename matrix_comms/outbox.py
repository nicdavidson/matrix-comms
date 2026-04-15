"""Outbound message log for Matrix transport.

Parallel to the Telegram outbox — same format, different file.
Lets other services (Claude Code, scripts) see what Matrix bot is sending
without parsing the full ship log.

File: ~/.starship/matrix-comms/outbox.jsonl
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

MAX_OUTBOX_BYTES = 1 * 1024 * 1024  # 1MB before rotation
MAX_ROTATIONS = 5


class Outbox:
    """Append-only JSONL log of outbound Matrix messages."""

    def __init__(self, starship_home: Path | None = None):
        if starship_home is None:
            starship_home = Path("~/.starship").expanduser()
        self._path = starship_home / "matrix-comms" / "outbox.jsonl"
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def _rotate(self) -> None:
        """Rotate outbox when it exceeds MAX_OUTBOX_BYTES."""
        # Shift existing rotations: .4 → drop, .3 → .4, ..., .1 → .2, current → .1
        for i in range(MAX_ROTATIONS - 1, 0, -1):
            src = self._path.with_suffix(f".jsonl.{i}")
            dst = self._path.with_suffix(f".jsonl.{i + 1}")
            if src.exists():
                if i + 1 > MAX_ROTATIONS:
                    src.unlink()
                else:
                    src.rename(dst)
        if self._path.exists():
            self._path.rename(self._path.with_suffix(".jsonl.1"))

    def record(
        self,
        *,
        room_id: str,
        crew: str,
        kind: str,
        content: str,
        transport: str = "matrix",
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Log an outbound Matrix message.

        Args:
            room_id: Matrix room ID.
            crew: Who sent it (e.g. "milo", "system").
            kind: "response", "streaming", "command", "error", "attachment".
            content: Message text (truncated to 500 chars).
            transport: Always "matrix" for this outbox.
            extra: Optional additional fields.
        """
        entry: dict[str, Any] = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()),
            "transport": transport,
            "room_id": room_id,
            "crew": crew,
            "kind": kind,
            "content": content[:500],
        }
        if extra:
            entry.update(extra)
        try:
            if self._path.exists() and self._path.stat().st_size >= MAX_OUTBOX_BYTES:
                self._rotate()
            with open(self._path, "a") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except Exception:
            pass  # never crash the bot over logging

    def recent(self, n: int = 10) -> list[dict[str, Any]]:
        """Read the last N outbox entries without loading the full file."""
        if not self._path.exists():
            return []
        try:
            # Read only the tail: seek backwards from end, grab enough bytes for n lines
            chunk_size = 4096
            entries: list[dict[str, Any]] = []
            with open(self._path, "rb") as f:
                f.seek(0, 2)  # seek to end
                file_size = f.tell()
                pos = file_size
                buf = b""
                while len(entries) < n and pos > 0:
                    read_size = min(chunk_size, pos)
                    pos -= read_size
                    f.seek(pos)
                    buf = f.read(read_size) + buf
                    lines = buf.split(b"\n")
                    # Keep leftover partial line at front for next iteration
                    buf = lines[0]
                    for line in reversed(lines[1:]):
                        if line.strip():
                            try:
                                entries.append(json.loads(line))
                            except Exception:
                                pass
                        if len(entries) >= n:
                            break
            return list(reversed(entries[:n]))
        except Exception:
            return []
