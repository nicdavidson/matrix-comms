"""Session brief — crew status pinned to their Matrix room.

The brief is a structured block written at session end and read at session
start. It gives each crew member continuity across spawns without needing
to re-read all their berth files from scratch.

Storage: Matrix room state event `net.starship.session_brief` — persists in
the room, survives bot restarts, readable by anyone in the room.

Format (plain text, injected into system prompt):
    CURRENT MISSION: <what I'm working on>
    LAST ACTIVE: <ISO timestamp>
    PENDING TASKS: <count> — <titles>
    CONTEXT: <2-3 lines of critical state>

Brief is also stored locally as a fallback in ~/.starship/berths/<crew>/brief.md
so it's available even if Matrix state read fails at startup.
"""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Optional

import nio

log = logging.getLogger(__name__)

BRIEF_STATE_TYPE = "net.starship.session_brief"


class SessionBrief:
    def __init__(self, crew_name: str, starship_home: Path) -> None:
        self.crew_name = crew_name
        self._local_path = starship_home / f"berths/{crew_name}/brief.md"
        self._local_path.parent.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------ #
    # Read                                                                 #
    # ------------------------------------------------------------------ #

    async def read(self, client: nio.AsyncClient, room_id: str) -> Optional[str]:
        """Read brief from Matrix room state, fall back to local file."""
        brief_text = await self._read_from_room(client, room_id)
        if brief_text:
            # Keep local copy in sync
            self._local_path.write_text(brief_text)
            return brief_text

        # Fallback to local
        if self._local_path.exists():
            log.info("brief: using local fallback for %s", self.crew_name)
            return self._local_path.read_text().strip() or None

        return None

    async def _read_from_room(self, client: nio.AsyncClient, room_id: str) -> Optional[str]:
        """Fetch brief from Matrix room state event."""
        try:
            resp = await client.room_get_state_event(room_id, BRIEF_STATE_TYPE, "")
            if isinstance(resp, nio.RoomGetStateEventError):
                # 404 = no brief yet, not an error
                if "not found" in resp.message.lower() or "404" in str(resp.status_code):
                    log.debug("brief: no existing brief for %s", self.crew_name)
                else:
                    log.warning("brief: state read failed: %s", resp.message)
                return None
            content = resp.content
            brief_text = content.get("text", "")
            return brief_text.strip() or None
        except Exception as e:
            log.warning("brief: exception reading room state: %s", e)
            return None

    def read_local(self) -> Optional[str]:
        """Read brief from local file only (sync, no Matrix)."""
        if self._local_path.exists():
            text = self._local_path.read_text().strip()
            return text or None
        return None

    # ------------------------------------------------------------------ #
    # Write                                                                #
    # ------------------------------------------------------------------ #

    async def write(
        self,
        client: nio.AsyncClient,
        room_id: str,
        mission: str,
        context: str = "",
        pending_task_titles: Optional[list[str]] = None,
    ) -> bool:
        """Write session brief to Matrix room state + local file."""
        now_str = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
        tasks_line = "none"
        if pending_task_titles:
            count = len(pending_task_titles)
            titles = " | ".join(pending_task_titles[:3])
            suffix = f" (+{count - 3} more)" if count > 3 else ""
            tasks_line = f"{count} pending — {titles}{suffix}"

        lines = [
            f"CURRENT MISSION: {mission.strip()}",
            f"LAST ACTIVE: {now_str}",
            f"PENDING TASKS: {tasks_line}",
        ]
        if context.strip():
            lines.append(f"CONTEXT: {context.strip()}")

        brief_text = "\n".join(lines)

        # Write to local file first (always works)
        self._local_path.write_text(brief_text + "\n")
        log.info("brief: local write ok for %s", self.crew_name)

        # Write to Matrix room state
        try:
            content = {
                "text": brief_text,
                "crew": self.crew_name,
                "updated_at": time.time(),
            }
            resp = await client.room_put_state(room_id, BRIEF_STATE_TYPE, content, state_key="")
            if isinstance(resp, nio.RoomPutStateError):
                log.warning("brief: Matrix state write failed: %s", resp.message)
                return False
            log.info("brief: Matrix state write ok for %s", self.crew_name)
            return True
        except Exception as e:
            log.warning("brief: exception writing room state: %s", e)
            return False

    def format_for_prompt(self, brief_text: str) -> str:
        """Format brief text for injection into system prompt."""
        return f"""# Session Brief — Read This First

{brief_text}

---

The above is your state from last session. Continue from where you left off.
If PENDING TASKS lists tasks, address them in order unless Captain gives you new direction."""
