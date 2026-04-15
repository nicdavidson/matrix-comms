"""Matrix bot — transport layer for Starship comms.

Connects to bridge.nicdavidson.net as @milo, listens in #milo room,
routes messages to Claude CLI, streams responses back.

Transport isolation: this bot ONLY responds in its assigned room to
messages from the Captain. It ignores all other senders. Sessions are
tagged with transport="matrix" so they never bleed into Telegram.

Commands (prefix with !):
  !new             — Fresh conversation
  !status          — Session info
  !model [name]    — Show/change model (claude|sonnet|opus|haiku)
  !session [name]  — Switch/create named session
  !cancel          — Kill running Claude process
  !thinking        — Ship status: session, queue, recent outbox
  !help            — Show commands
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import nio

from .brief import SessionBrief
from .crew import CAPTAIN, MILO, ROOM_ALIASES, is_captain, is_authorized_sender
from .formatting import md_to_matrix_html, extract_attachments, split_message, format_crew_header
from .outbox import Outbox
from .sessions import SessionManager, Session
from .tasks import TaskQueue

from . import smem_async

try:
    from common.token_log import log_tokens
except ImportError:
    log_tokens = None  # type: ignore

log = logging.getLogger(__name__)

MODEL_ALLOWLIST = {"claude", "sonnet", "opus", "haiku"}
MODEL_MAP = {
    "claude":  "claude-sonnet-4-6",
    "sonnet":  "claude-sonnet-4-6",
    "opus":    "claude-opus-4-6",
    "haiku":   "claude-haiku-4-5-20251001",
}

# Continuations: if Claude hits max_turns, auto-continue up to this many times
MAX_CONTINUATIONS = 3


class MatrixBot:
    def __init__(
        self,
        homeserver: str,
        matrix_id: str,
        password: str,
        crew_name: str,
        role_abbrev: str,
        starship_home: Path,
        claude_cli_path: str,
        max_turns: int,
        timeout_s: float,
        system_prompt: str,
        sessions_db: Path,
        streaming_interval_s: float = 1.0,
    ):
        self.homeserver = homeserver
        self.matrix_id = matrix_id
        self.password = password
        self.crew_name = crew_name
        self.role_abbrev = role_abbrev
        self.starship_home = starship_home
        self.claude_cli_path = claude_cli_path
        self.max_turns = max_turns
        self.timeout_s = timeout_s
        self.system_prompt = system_prompt
        self.streaming_interval_s = streaming_interval_s

        self.sessions = SessionManager(sessions_db)
        self.outbox = Outbox(starship_home)
        self.tasks = TaskQueue(starship_home / "tasks.db")
        self.brief = SessionBrief(crew_name, starship_home)
        self._brief_text: str | None = None  # loaded at startup, injected into prompts
        self._role: str = ""       # set by main, used for prompt refresh
        self._role_abbrev_str: str = role_abbrev  # already have this

        # Matrix client (nio)
        store_path = starship_home / "matrix-comms" / "store"
        store_path.mkdir(parents=True, exist_ok=True)
        self.client = nio.AsyncClient(
            homeserver,
            matrix_id,
            store_path=str(store_path),
        )

        # Runtime state
        self._room_id: str | None = None        # resolved room ID for #milo
        self._processing = False
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=10)
        self._active_proc: asyncio.subprocess.Process | None = None
        self._boot_time = time.monotonic()
        self._boot_ts_ms: int = int(time.time() * 1000)  # ignore events older than boot
        self._last_prompt: str | None = None    # for !retry

    # ------------------------------------------------------------------ #
    # Room history                                                         #
    # ------------------------------------------------------------------ #

    async def fetch_room_history(self, limit: int = 30) -> list[dict]:
        """Fetch recent messages from the Matrix room.

        Returns list of dicts: [{sender, timestamp, body, is_bot}, ...]
        Filters out streaming edits, thinking spinners, and footers.
        """
        if not self._room_id:
            return []

        try:
            # Need a sync token — use the client's current one
            sync_token = self.client.next_batch
            if not sync_token:
                log.warning("no sync token available for room history")
                return []

            resp = await self.client.room_messages(
                self._room_id, start=sync_token, limit=limit * 3  # over-fetch to account for filtering
            )
            if not isinstance(resp, nio.RoomMessagesResponse):
                log.warning("room_messages failed: %s", resp)
                return []

            messages = []
            seen_bodies = set()  # deduplicate streaming edits

            for event in reversed(resp.chunk):
                if not isinstance(event, nio.RoomMessageText):
                    continue

                body = event.body
                # Skip streaming artifacts
                if body == "..." or body.startswith("⟳") or body.startswith("⟲"):
                    continue
                if "_thinking..." in body:
                    continue
                if body.startswith("───"):
                    continue
                # Skip edit markers (body starts with "* ")
                if body.startswith("* "):
                    body = body[2:]

                # Deduplicate by first 80 chars (streaming edits share prefix)
                prefix = body[:80]
                if prefix in seen_bodies:
                    continue
                seen_bodies.add(prefix)

                sender = event.sender.split(":")[0].lstrip("@")
                is_bot = event.sender == self.matrix_id

                messages.append({
                    "sender": sender,
                    "timestamp": event.server_timestamp,
                    "body": body,
                    "is_bot": is_bot,
                })

            # Trim to requested limit and return chronological order
            return messages[-limit:]

        except Exception as e:
            log.warning("fetch_room_history failed: %s", e)
            return []

    def format_history_for_prompt(self, messages: list[dict], max_chars: int = 3000) -> str:
        """Format room history as context for Claude prompt injection."""
        if not messages:
            return ""

        lines = ["<room-history>", "Recent conversation from Matrix (for context continuity):"]
        total = 0
        for msg in messages:
            sender = "Captain" if not msg["is_bot"] else "Milo"
            body = msg["body"][:500]
            line = f"[{sender}] {body}"
            if total + len(line) > max_chars:
                lines.append("... (earlier messages truncated)")
                break
            lines.append(line)
            total += len(line)
        lines.append("</room-history>")
        return "\n".join(lines)

    # ------------------------------------------------------------------ #
    # Startup                                                              #
    # ------------------------------------------------------------------ #

    async def start(self) -> None:
        log.info("logging in as %s", self.matrix_id)
        resp = await self.client.login(self.password)
        if isinstance(resp, nio.LoginError):
            log.error("login failed: %s", resp.message)
            sys.exit(1)
        log.info("logged in, access token: %s...", self.client.access_token[:16])

        # Resolve room ID from alias
        await self._resolve_room()

        # Register callbacks
        self.client.add_event_callback(self._on_message, nio.RoomMessageText)
        self.client.add_event_callback(self._on_image, nio.RoomMessageImage)
        self.client.add_event_callback(self._on_invite, nio.InviteMemberEvent)

        # Do an initial sync to get current position — events before this are ignored
        log.info("syncing to get current position...")
        await self.client.sync(timeout=5000)
        log.info("boot sync complete, ignoring pre-boot events (boot_ts_ms: %s)", self._boot_ts_ms)

        # Start queue processor
        asyncio.create_task(self._process_queue())

        # Load session brief
        self._brief_text = await self.brief.read(self.client, self._room_id)
        if self._brief_text:
            log.info("brief loaded for %s", self.crew_name)

        # Announce online with task count
        pending = self.tasks.pending(self.crew_name)
        task_note = f" | {len(pending)} pending task{'s' if len(pending) != 1 else ''}" if pending else ""
        await self._send(f"[{self.role_abbrev} {self.crew_name.title()}] Online. Transport: Matrix | Session: ready{task_note}")
        log.info("matrix bot online in room %s", self._room_id)

        # Sync loop with reconnection
        await self._sync_with_reconnect()

    async def _sync_with_reconnect(self) -> None:
        """Run sync_forever with exponential backoff reconnection on failure."""
        backoff = 5.0
        max_backoff = 300.0
        attempt = 0

        while True:
            try:
                log.info("starting sync loop (attempt %d)", attempt + 1)
                await self.client.sync_forever(timeout=30000, full_state=True)
                # sync_forever returned cleanly — exit
                break
            except asyncio.CancelledError:
                raise
            except Exception as e:
                attempt += 1
                log.error("sync loop crashed (attempt %d): %s — reconnecting in %.0fs", attempt, e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

                # Re-login and re-resolve room on reconnect
                try:
                    resp = await self.client.login(self.password)
                    if isinstance(resp, nio.LoginError):
                        log.error("reconnect login failed: %s", resp.message)
                        continue
                    await self._resolve_room()
                    log.info("reconnected successfully")
                    backoff = 5.0  # reset backoff on successful reconnect
                    await self._send(f"_{self.crew_name.title()} reconnected after connection loss._")
                except Exception as reconnect_err:
                    log.error("reconnect attempt failed: %s", reconnect_err)

    async def _resolve_room(self) -> None:
        """Resolve the crew member's room alias to a room ID."""
        alias = ROOM_ALIASES.get(self.crew_name)
        if not alias:
            log.error("no room alias configured for crew member: %s", self.crew_name)
            sys.exit(1)

        resp = await self.client.room_resolve_alias(alias)
        if isinstance(resp, nio.RoomResolveAliasError):
            log.error("could not resolve room alias %s: %s", alias, resp.message)
            sys.exit(1)

        self._room_id = resp.room_id
        log.info("resolved %s → %s", alias, self._room_id)

        # Join if not already in the room
        await self.client.join(self._room_id)

    # ------------------------------------------------------------------ #
    # Event handlers                                                       #
    # ------------------------------------------------------------------ #

    async def _on_invite(self, room: nio.MatrixRoom, event: nio.InviteMemberEvent) -> None:
        """Auto-accept invites to our assigned rooms."""
        if event.state_key == self.matrix_id:
            log.info("accepting invite to %s", room.room_id)
            await self.client.join(room.room_id)

    async def _on_message(self, room: nio.MatrixRoom, event: nio.RoomMessageText) -> None:
        """Handle incoming text messages."""

        # Ignore pre-boot messages
        if event.server_timestamp < self._boot_ts_ms:
            return

        # TRANSPORT ISOLATION: only respond in our assigned room
        if room.room_id != self._room_id:
            return

        # Ignore our own messages
        if event.sender == self.matrix_id:
            return

        # Only respond to Captain
        if not is_authorized_sender(event.sender):
            return

        # Ignore message edits (m.replace) — edits arrive as new events with m.relates_to
        relates_to = getattr(event, "source", {}).get("content", {}).get("m.relates_to", {})
        if relates_to.get("rel_type") == "m.replace":
            return

        body = event.body.strip()
        if not body:
            return

        log.info("message from %s in %s: %s",
                 event.sender, room.room_id, body[:80])

        # Route commands
        if body.startswith("!"):
            await self._handle_command(body)
            return

        text = body

        # Queue for Claude
        try:
            self._queue.put_nowait({"text": text, "room_id": room.room_id})
        except asyncio.QueueFull:
            await self._send("Queue full — finish what I'm doing first.")

    async def _on_image(self, room: nio.MatrixRoom, event: nio.RoomMessageImage) -> None:
        """Handle incoming image messages — download and queue for Claude vision."""

        # Same guards as text messages
        if event.server_timestamp < self._boot_ts_ms:
            return
        if room.room_id != self._room_id:
            return
        if event.sender == self.matrix_id:
            return
        if not is_authorized_sender(event.sender):
            return

        log.info("image from %s: %s", event.sender, event.body)

        # Determine extension from mimetype
        mimetype = getattr(event, "mimetype", "") or ""
        ext = ".jpg"
        if "png" in mimetype:
            ext = ".png"
        elif "gif" in mimetype:
            ext = ".gif"
        elif "webp" in mimetype:
            ext = ".webp"

        # Download from Matrix media server
        try:
            resp = await self.client.download(event.url)
            if isinstance(resp, nio.DownloadError):
                log.error("failed to download image: %s", resp.message)
                await self._send("_(failed to download image)_")
                return

            # Save to temp file
            tmp = tempfile.NamedTemporaryFile(
                suffix=ext, prefix="matrix-img-", delete=False
            )
            tmp.write(resp.body)
            tmp.close()
            img_path = tmp.name
            log.info("image saved to %s (%d bytes)", img_path, len(resp.body))

        except Exception as e:
            log.exception("error downloading image")
            await self._send(f"_(error downloading image: {e})_")
            return

        # Build prompt — include caption if provided, then image path
        caption = event.body.strip() if event.body and event.body != "Image" else ""
        if caption:
            prompt = f"{caption}\n\n[Image: {img_path}]"
        else:
            prompt = f"[Image: {img_path}]"

        # Queue for Claude
        try:
            self._queue.put_nowait({"text": prompt, "room_id": room.room_id, "image_path": img_path})
        except asyncio.QueueFull:
            Path(img_path).unlink(missing_ok=True)
            await self._send("Queue full — finish what I'm doing first.")

    # ------------------------------------------------------------------ #
    # Command handling                                                     #
    # ------------------------------------------------------------------ #

    async def _handle_command(self, body: str) -> None:
        parts = body[1:].split()
        cmd = parts[0].lower() if parts else ""
        args = parts[1:]

        if cmd == "help":
            await self._cmd_help()
        elif cmd == "new":
            await self._cmd_new()
        elif cmd == "retry":
            await self._cmd_retry()
        elif cmd == "status":
            await self._cmd_status()
        elif cmd == "model":
            await self._cmd_model(args)
        elif cmd == "session":
            await self._cmd_session(args)
        elif cmd == "cancel":
            await self._cmd_cancel()
        elif cmd == "thinking":
            await self._cmd_thinking()
        elif cmd == "task":
            await self._cmd_task(args)
        elif cmd == "tasks":
            await self._cmd_tasks(args)
        elif cmd == "done":
            await self._cmd_done(args)
        elif cmd == "brief":
            await self._cmd_brief(args)
        elif cmd == "history":
            await self._cmd_history(args)
        else:
            await self._send(f"Unknown command: !{cmd}. Try !help")

    async def _cmd_help(self) -> None:
        lines = [
            f"{format_crew_header(self.crew_name.title(), self.role_abbrev)} — Commands",
            "",
            "**Session**",
            "**!new** — Fresh conversation",
            "**!retry** — Re-send last prompt",
            "**!status** — Session info",
            "**!model [name]** — Show/change model (claude|sonnet|opus|haiku)",
            "**!session [name]** — Switch/create named session",
            "**!cancel** — Kill running Claude process",
            "**!thinking** — Ship status",
            "",
            "**Tasks**",
            "**!task [title]** — Create a task",
            "**!tasks [all]** — List tasks",
            "**!done [id] [notes]** — Mark task complete",
            "",
            "**Brief**",
            "**!brief** — Show current session brief",
            "**!brief set [text]** — Write session brief",
            "",
            "**Context**",
            "**!history [N]** — Show last N messages (default 20)",
            "",
            "**!help** — This message",
        ]
        await self._send("\n".join(lines))

    async def _cmd_new(self) -> None:
        session = self.sessions.rotate(self._room_id or "", self.crew_name)
        self._last_prompt = None  # clear retry on new session
        # Refresh system prompt from files so personality updates don't need a restart
        try:
            from .prompt import assemble_system_prompt
            self.system_prompt = assemble_system_prompt(
                crew_name=self.crew_name,
                role=self._role,
                role_abbrev=self.role_abbrev,
            )
            log.info("system prompt refreshed on !new")
        except Exception as e:
            log.warning("failed to refresh system prompt: %s", e)
        await self._send(f"New session started: `{session.name}` ({session.claude_session_id[:8]})")
        self.outbox.record(room_id=self._room_id or "", crew=self.crew_name, kind="command", content="!new")

    async def _cmd_retry(self) -> None:
        if not self._last_prompt:
            await self._send("Nothing to retry.")
            return
        if self._processing:
            await self._send("Already processing — cancel first with !cancel.")
            return
        await self._send(f"_Retrying: {self._last_prompt[:80]}..._")
        try:
            self._queue.put_nowait({"text": self._last_prompt, "room_id": self._room_id or ""})
        except asyncio.QueueFull:
            await self._send("Queue full.")

    async def _cmd_status(self) -> None:
        session = self.sessions.get_active(self.crew_name)
        if not session:
            await self._send("No active session.")
            return
        age_min = int((time.time() - session.created_at) / 60)
        idle_min = int((time.time() - session.last_active_at) / 60)
        lines = [
            f"**Session:** {session.name} ({session.claude_session_id[:8]})",
            f"**Model:** {session.model} → {MODEL_MAP.get(session.model, session.model)}",
            f"**Messages:** {session.message_count}",
            f"**Age:** {age_min}m | **Idle:** {idle_min}m",
            f"**Transport:** {session.transport}",
        ]
        await self._send("\n".join(lines))

    async def _cmd_model(self, args: list[str]) -> None:
        session = self.sessions.get_active(self.crew_name)
        if not args:
            current = session.model if session else "none"
            await self._send(f"Current model: **{current}** → {MODEL_MAP.get(current, current)}\nOptions: {', '.join(MODEL_ALLOWLIST)}")
            return
        model = args[0].lower()
        if model not in MODEL_ALLOWLIST:
            await self._send(f"Unknown model: {model}. Options: {', '.join(MODEL_ALLOWLIST)}")
            return
        if session:
            self.sessions.set_model(self.crew_name, session.name, model)
        await self._send(f"Model set to **{model}** → {MODEL_MAP.get(model, model)}")

    async def _cmd_session(self, args: list[str]) -> None:
        if not args:
            sessions = self.sessions.list_sessions(self.crew_name)
            if not sessions:
                await self._send("No sessions.")
                return
            lines = ["**Sessions:**"]
            for s in sessions:
                active = " ← active" if s.is_active else ""
                lines.append(f"  • `{s.name}` ({s.claude_session_id[:8]}) [{s.model}] {s.message_count}msgs{active}")
            await self._send("\n".join(lines))
            return
        name = args[0]
        model = args[1].lower() if len(args) > 1 else "claude"
        existing = self.sessions.get_by_name(self.crew_name, name)
        if existing:
            self.sessions.switch(self.crew_name, name)
            await self._send(f"Switched to session: `{name}` ({existing.claude_session_id[:8]})")
        else:
            session = self.sessions.create(self._room_id or "", self.crew_name, name, model)
            await self._send(f"Created session: `{name}` ({session.claude_session_id[:8]})")

    async def _cmd_cancel(self) -> None:
        if self._active_proc and self._active_proc.returncode is None:
            try:
                import os
                import signal
                # Kill the whole process group so child processes (bash, file ops) also die
                os.killpg(os.getpgid(self._active_proc.pid), signal.SIGKILL)
            except Exception:
                try:
                    self._active_proc.kill()
                except Exception:
                    pass
            self._active_proc = None
            await self._send("Cancelled.")
        else:
            await self._send("Nothing running.")
        # Drain queue (safe loop — get_nowait raises QueueEmpty when done)
        drained = 0
        while drained < 100:
            try:
                self._queue.get_nowait()
                drained += 1
            except asyncio.QueueEmpty:
                break

    async def _cmd_thinking(self) -> None:
        session = self.sessions.get_active(self.crew_name)
        recent = self.outbox.recent(5)
        lines = [f"**{format_crew_header(self.crew_name.title(), self.role_abbrev)} — Status**", ""]

        if session:
            idle_min = int((time.time() - session.last_active_at) / 60)
            lines.append(f"**Session:** {session.name} ({session.claude_session_id[:8]}) [{session.model}] idle {idle_min}m")
        else:
            lines.append("**Session:** none")

        lines.append(f"**Queue:** {self._queue.qsize()} pending | Processing: {'yes' if self._processing else 'no'}")
        lines.append("")

        if recent:
            lines.append("**Recent outbox:**")
            for entry in recent[-3:]:
                ts = entry.get("ts", "")[-8:]
                kind = entry.get("kind", "")
                preview = entry.get("content", "")[:60]
                lines.append(f"  `{ts}` [{kind}] {preview}")

        await self._send("\n".join(lines))

    async def _cmd_task(self, args: list[str]) -> None:
        """Assign a task. Usage: !task title..."""
        if not args:
            await self._send("Usage: `!task title`")
            return

        title = " ".join(args)
        task = self.tasks.assign(self.crew_name, title, created_by="captain")
        await self._send(
            f"Task created\n"
            f"`{task.id[:8]}` — {task.title}"
        )

    async def _cmd_tasks(self, args: list[str]) -> None:
        """List tasks. Usage: !tasks [all]"""
        target_crew = self.crew_name
        show_all = "all" in args

        if show_all:
            tasks = self.tasks.all_for_crew(target_crew)
        else:
            tasks = self.tasks.pending(target_crew)

        if not tasks:
            status_note = "tasks" if show_all else "pending tasks"
            await self._send(f"No {status_note} for **{target_crew}**.")
            return

        label = "All tasks" if show_all else "Pending tasks"
        lines = [f"**{label} — {target_crew}**", ""]
        for t in tasks:
            lines.append(t.summary())
            if t.description:
                lines.append(f"  _{t.description}_")

        await self._send("\n".join(lines))

    async def _cmd_done(self, args: list[str]) -> None:
        """Mark a task done. Usage: !done [task_id] [notes...]"""
        if not args:
            # Mark first pending task done
            pending = self.tasks.pending(self.crew_name)
            if not pending:
                await self._send("No pending tasks.")
                return
            task = pending[0]
            notes = ""
        else:
            task = self.tasks.get(args[0])
            if not task:
                # Maybe they didn't pass an ID — treat whole thing as notes for first pending
                pending = self.tasks.pending(self.crew_name)
                if not pending:
                    await self._send(f"Task `{args[0]}` not found.")
                    return
                task = pending[0]
                notes = " ".join(args)
            else:
                notes = " ".join(args[1:])

        self.tasks.complete(task.id, notes)
        await self._send(f"✅ Done: **{task.title}**" + (f"\n_{notes}_" if notes else ""))

        # Check remaining
        remaining = self.tasks.pending(self.crew_name)
        if remaining:
            await self._send(f"Next up: {remaining[0].summary()}")

    async def _cmd_brief(self, args: list[str]) -> None:
        """Show or set session brief."""
        if not args or args[0].lower() != "set":
            # Show current brief
            brief = self._brief_text or self.brief.read_local()
            if brief:
                await self._send(f"**Session Brief — {self.crew_name.title()}**\n\n```\n{brief}\n```")
            else:
                await self._send("No session brief set. Use `!brief set [text]` to write one.")
            return

        # Set brief from command args
        text = " ".join(args[1:])
        if not text:
            await self._send("Usage: `!brief set <mission text>`")
            return

        pending_titles = [t.title for t in self.tasks.pending(self.crew_name)]
        ok = await self.brief.write(
            self.client, self._room_id,
            mission=text,
            pending_task_titles=pending_titles,
        )
        self._brief_text = await self.brief.read(self.client, self._room_id)
        if ok:
            await self._send(f"Brief updated.")
        else:
            await self._send(f"Brief saved locally (Matrix state write failed).")

    async def _cmd_history(self, args: list[str]) -> None:
        """Show recent room history. Usage: !history [N]"""
        limit = 20
        if args:
            try:
                limit = min(int(args[0]), 50)
            except ValueError:
                pass

        messages = await self.fetch_room_history(limit)
        if not messages:
            await self._send("No history available.")
            return

        from datetime import datetime
        lines = [f"**Last {len(messages)} messages:**", ""]
        for msg in messages:
            dt = datetime.fromtimestamp(msg["timestamp"] / 1000).strftime("%H:%M")
            sender = msg["sender"]
            body = msg["body"][:200].replace("\n", " | ")
            lines.append(f"`{dt}` **{sender}:** {body}")

        await self._send("\n".join(lines))

    # ------------------------------------------------------------------ #
    # Queue processing + Claude                                            #
    # ------------------------------------------------------------------ #

    async def _process_queue(self) -> None:
        """Drain and process the message queue continuously."""
        while True:
            msg = await self._queue.get()
            self._processing = True
            try:
                await self._handle_message(msg)
            except Exception as e:
                log.exception("error processing message")
                await self._send(f"Error: {e}")
            finally:
                self._processing = False

    async def _handle_message(self, msg: dict[str, Any]) -> None:
        """Process a single message through Claude with streaming."""
        from .claude_runner import spawn_claude, ClaudeError, RateLimitError, OverloadedError, SessionNotFoundError

        text = msg["text"]
        room_id = msg["room_id"]

        # Get or create session
        session = self.sessions.get_active(self.crew_name)
        if session is None:
            session = self.sessions.create(room_id, self.crew_name)
        elif self.sessions.is_stale(session):
            log.info("session %s is stale, auto-rotating", session.name)
            session = self.sessions.rotate(room_id, self.crew_name)
            await self._send("_Session was stale — started fresh._")

        # Batch any additional queued messages
        batched = [text]
        while not self._queue.empty():
            try:
                extra = self._queue.get_nowait()
                batched.append(extra["text"])
            except asyncio.QueueEmpty:
                break
        prompt = "\n\n".join(batched)
        self._last_prompt = prompt  # store for !retry

        model_name = MODEL_MAP.get(session.model, MODEL_MAP["claude"])
        # New session (no messages yet) = don't resume, let Claude create it
        is_new_session = session.message_count == 0

        # Build augmented system prompt: base + brief + pending tasks + memory
        augmented_prompt = self.system_prompt
        if is_new_session:
            extras = []
            if self._brief_text:
                extras.append(self.brief.format_for_prompt(self._brief_text))
            pending = self.tasks.pending(self.crew_name)
            if pending:
                task_lines = ["# Pending Tasks — Work Through These"]
                for t in pending:
                    task_lines.append(f"- `{t.id[:8]}` **{t.title}**" + (f": {t.description}" if t.description else ""))
                task_lines.append("\nAddress pending tasks unless Captain gives you new direction.")
                extras.append("\n".join(task_lines))
            # Semantic memory: query ship + personal memory for session context
            try:
                mem_results = await smem_async.query_all(
                    f"{self.crew_name} session start — recent context, active missions, lessons",
                    top_k=5, timeout=5.0,
                )
                mem_context = smem_async.format_memory_context(mem_results, max_chars=1500)
                if mem_context:
                    extras.append(mem_context)
                    log.info("smem: injected %d chars of session-start context", len(mem_context))
            except Exception as e:
                log.warning("smem session-start query failed: %s", e)
            # Room history: inject recent conversation for context continuity
            try:
                history = await self.fetch_room_history(limit=20)
                history_context = self.format_history_for_prompt(history, max_chars=3000)
                if history_context:
                    extras.append(history_context)
                    log.info("room history: injected %d messages (%d chars)",
                             len(history), len(history_context))
            except Exception as e:
                log.warning("room history injection failed: %s", e)
            if extras:
                augmented_prompt = self.system_prompt + "\n\n---\n\n" + "\n\n---\n\n".join(extras)

        # Per-message semantic memory: query based on user's actual prompt
        memory_prefix = ""
        try:
            msg_results = await smem_async.query_all(
                prompt[:300], top_k=3, timeout=4.0,
            )
            memory_prefix = smem_async.format_memory_context(msg_results, max_chars=1000)
            if memory_prefix:
                log.info("smem: injected %d chars of per-message context", len(memory_prefix))
        except Exception as e:
            log.warning("smem per-message query failed: %s", e)

        # Prepend memory context to the user prompt so Claude sees it
        if memory_prefix:
            prompt = f"<semantic-memory>\n{memory_prefix}\n</semantic-memory>\n\n{prompt}"

        # Send placeholder for streaming updates
        placeholder_event_id = await self._send_placeholder("...")

        accumulated = []
        last_send = time.monotonic()
        placeholder_text = ""
        start_time = time.monotonic()
        is_tool_chunk = False

        async def on_delta(chunk: str, force: bool = False) -> None:
            nonlocal last_send, placeholder_text
            accumulated.append(chunk)
            now = time.monotonic()
            if force or now - last_send >= self.streaming_interval_s:
                current = "".join(accumulated)
                if current.strip() and current != placeholder_text:
                    await self._update_message(placeholder_event_id, current + " ▋")
                    placeholder_text = current
                    last_send = now

        async def on_tool_delta(chunk: str) -> None:
            """Tool use chunks always push through immediately."""
            await on_delta(chunk, force=True)

        async def _heartbeat_loop() -> None:
            """Edit placeholder every 5s during silent tool execution gaps."""
            spinners = ["⟳", "⟲"]
            i = 0
            while True:
                await asyncio.sleep(5)
                elapsed = int(time.monotonic() - start_time)
                current = "".join(accumulated)
                spinner = spinners[i % len(spinners)]
                i += 1
                if current.strip():
                    display = current + f" {spinner} _{elapsed}s_"
                else:
                    display = f"{spinner} _thinking... {elapsed}s_"
                await self._update_message(placeholder_event_id, display)

        # Thinking indicator + heartbeat
        typing_task = asyncio.create_task(self._typing_loop(room_id))
        heartbeat_task = asyncio.create_task(_heartbeat_loop())

        continuations = 0
        result_text = ""
        result = None  # ClaudeResult — may be unset if error occurs before spawn returns

        try:
            while True:
                self._active_proc = None
                result = await spawn_claude(
                    prompt=prompt,
                    session_id=session.claude_session_id,
                    resume=not is_new_session,
                    claude_cli_path=self.claude_cli_path,
                    max_turns=self.max_turns,
                    timeout_s=self.timeout_s,
                    system_prompt=augmented_prompt,
                    model_name=model_name,
                    crew_name=self.crew_name,
                    on_delta=on_delta,
                    on_tool_delta=on_tool_delta,
                    on_proc=lambda p: setattr(self, '_active_proc', p),
                )
                self._active_proc = None

                # Update session ID if Claude assigned a new one
                if result.session_id and result.session_id != session.claude_session_id:
                    self.sessions.update_session_id(session, result.session_id)

                result_text = result.text or "".join(accumulated)
                self.sessions.touch(session)
                is_new_session = False  # subsequent turns always resume

                # Log token usage
                if log_tokens and (result.input_tokens or result.output_tokens):
                    try:
                        log_tokens(
                            crew=self.crew_name,
                            session_id=result.session_id,
                            model=result.model,
                            provider="anthropic",
                            input_tokens=result.input_tokens,
                            output_tokens=result.output_tokens,
                            cache_creation_tokens=result.cache_creation_tokens,
                            cache_read_tokens=result.cache_read_tokens,
                            cost_usd=result.cost_usd,
                            interface="matrix",
                        )
                    except Exception as e:
                        log.debug("token logging failed: %s", e)

                # Auto-continue if hit turn limit
                if result.num_turns >= self.max_turns and continuations < MAX_CONTINUATIONS:
                    continuations += 1
                    await self._send(f"_(hit turn limit, continuing... {continuations}/{MAX_CONTINUATIONS})_")
                    prompt = "Continue."
                    accumulated.clear()
                    placeholder_event_id = await self._send_placeholder("...")
                    last_send = time.monotonic()
                    start_time = time.monotonic()
                    placeholder_text = ""
                    continue
                break

        except RateLimitError:
            log.warning("rate limited, will retry after backoff")
            self.outbox.record(room_id=room_id, crew=self.crew_name, kind="error", content="rate_limit")
            # Retry once after 5s backoff
            await self._update_message(placeholder_event_id, "_Rate limited — retrying in 5s..._")
            await asyncio.sleep(5)
            try:
                accumulated.clear()
                placeholder_event_id = await self._send_placeholder("...")
                last_send = time.monotonic()
                start_time = time.monotonic()
                result = await spawn_claude(
                    prompt=prompt,
                    session_id=session.claude_session_id,
                    resume=not is_new_session,
                    claude_cli_path=self.claude_cli_path,
                    max_turns=self.max_turns,
                    timeout_s=self.timeout_s,
                    system_prompt=augmented_prompt,
                    model_name=model_name,
                    crew_name=self.crew_name,
                    on_delta=on_delta,
                    on_tool_delta=on_tool_delta,
                    on_proc=lambda p: setattr(self, '_active_proc', p),
                )
                result_text = result.text or "".join(accumulated)
                if result.session_id and result.session_id != session.claude_session_id:
                    self.sessions.update_session_id(session, result.session_id)
                self.sessions.touch(session)
            except Exception as retry_err:
                result_text = f"Rate limited — retry also failed: {retry_err}"
                self.outbox.record(room_id=room_id, crew=self.crew_name, kind="error", content="rate_limit_retry_failed")
        except OverloadedError as e:
            log.warning("API overloaded (500/529): %s — rotating and retrying with history", e)
            self.outbox.record(room_id=room_id, crew=self.crew_name, kind="error", content=f"overloaded: {e}")
            await self._update_message(placeholder_event_id, "_API overloaded — recovering with room history..._")
            session = self.sessions.rotate(room_id, self.crew_name)

            try:
                history = await self.fetch_room_history(limit=20)
                history_context = self.format_history_for_prompt(history, max_chars=3000)
            except Exception:
                history_context = ""

            recovery_extras = [self.system_prompt]
            if history_context:
                recovery_extras.append(history_context)
            recovery_system = "\n\n---\n\n".join(recovery_extras)

            await asyncio.sleep(3)  # brief backoff before retry
            try:
                accumulated.clear()
                placeholder_event_id = await self._send_placeholder("...")
                last_send = time.monotonic()
                start_time = time.monotonic()
                result = await spawn_claude(
                    prompt=prompt,
                    session_id=session.claude_session_id,
                    resume=False,
                    claude_cli_path=self.claude_cli_path,
                    max_turns=self.max_turns,
                    timeout_s=self.timeout_s,
                    system_prompt=recovery_system,
                    model_name=model_name,
                    crew_name=self.crew_name,
                    on_delta=on_delta,
                    on_tool_delta=on_tool_delta,
                    on_proc=lambda p: setattr(self, '_active_proc', p),
                )
                result_text = result.text or "".join(accumulated)
                if result.session_id and result.session_id != session.claude_session_id:
                    self.sessions.update_session_id(session, result.session_id)
                self.sessions.touch(session)
                log.info("recovered from overloaded error with room history injection")
            except Exception as retry_err:
                result_text = f"API overloaded — recovery also failed: {retry_err}"
        except SessionNotFoundError:
            log.warning("session not found, rotating with history")
            session = self.sessions.rotate(room_id, self.crew_name)
            result_text = "Session expired — rotated to fresh session. Try again."
            self.outbox.record(room_id=room_id, crew=self.crew_name, kind="error", content="session_not_found")
        except ClaudeError as e:
            error_str = str(e)
            log.warning("claude error: %s — rotating session and retrying with history", error_str)
            self.outbox.record(room_id=room_id, crew=self.crew_name, kind="error", content=error_str)

            # API 500s kill the session. Rotate and retry with room history for context.
            if "500" in error_str or "Internal server error" in error_str:
                await self._update_message(placeholder_event_id, "_API error — recovering with room history..._")
                session = self.sessions.rotate(room_id, self.crew_name)

                # Rebuild prompt with room history context
                try:
                    history = await self.fetch_room_history(limit=20)
                    history_context = self.format_history_for_prompt(history, max_chars=3000)
                except Exception:
                    history_context = ""

                recovery_extras = [self.system_prompt]
                if history_context:
                    recovery_extras.append(history_context)
                recovery_system = "\n\n---\n\n".join(recovery_extras)

                try:
                    accumulated.clear()
                    placeholder_event_id = await self._send_placeholder("...")
                    last_send = time.monotonic()
                    start_time = time.monotonic()
                    result = await spawn_claude(
                        prompt=prompt,
                        session_id=session.claude_session_id,
                        resume=False,  # fresh session
                        claude_cli_path=self.claude_cli_path,
                        max_turns=self.max_turns,
                        timeout_s=self.timeout_s,
                        system_prompt=recovery_system,
                        model_name=model_name,
                        crew_name=self.crew_name,
                        on_delta=on_delta,
                        on_tool_delta=on_tool_delta,
                        on_proc=lambda p: setattr(self, '_active_proc', p),
                    )
                    result_text = result.text or "".join(accumulated)
                    if result.session_id and result.session_id != session.claude_session_id:
                        self.sessions.update_session_id(session, result.session_id)
                    self.sessions.touch(session)
                    log.info("recovered from 500 with room history injection")
                except Exception as retry_err:
                    result_text = f"Claude error (recovery also failed): {retry_err}"
            else:
                result_text = f"Claude error: {e}"
        finally:
            typing_task.cancel()
            heartbeat_task.cancel()
            try:
                await typing_task
            except asyncio.CancelledError:
                pass
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass

        # Extract attachments from whichever text we'll use
        source_text = "".join(accumulated) if accumulated else result_text
        _, attachment_paths = extract_attachments(source_text)
        clean_text, _ = extract_attachments(result_text)

        # Finalize streaming message.
        # The placeholder was progressively edited during streaming with accumulated
        # text (prose + tool deltas). Just freeze it — remove cursor, keep content.
        # Do NOT replace with result_text, which strips tool deltas and loses content
        # Captain was reading.
        streamed_raw = "".join(accumulated).replace(" ▋", "").strip()
        streamed_text, _ = extract_attachments(streamed_raw)
        if streamed_text and placeholder_event_id:
            # Freeze streaming message — remove cursor, keep content
            chunks = split_message(streamed_text)
            await self._update_message(placeholder_event_id, chunks[0])
            # If streamed text is too long for one message, send overflow as new messages
            for chunk in chunks[1:]:
                await self._send(chunk)
        elif not streamed_text:
            # No streaming happened (edge case) — use result_text
            if clean_text.strip():
                if placeholder_event_id:
                    await self._update_message(placeholder_event_id, clean_text)
                else:
                    for chunk in split_message(clean_text):
                        await self._send(chunk)
            elif placeholder_event_id:
                await self._update_message(placeholder_event_id, "_(no response)_")
            else:
                await self._send("_(no response)_")

        # Send work summary footer (tool calls + thinking visibility)
        if result is not None:
            log.info("work summary: tool_calls=%s, thinking=%.1fs",
                     len(result.tool_calls) if result.tool_calls else 0,
                     result.thinking_seconds)
            footer = self._build_work_summary(result, time.monotonic() - start_time)
            if footer:
                log.info("sending footer (%d chars)", len(footer))
                await self._send(footer)
            else:
                log.info("no footer (simple text reply)")

        # Send attachments
        for path in attachment_paths:
            await self._send_file(path)

        # Log to outbox
        self.outbox.record(
            room_id=room_id,
            crew=self.crew_name,
            kind="response",
            content=clean_text,
        )

        # Auto-write session brief for continuity across spawns
        asyncio.create_task(self._auto_write_brief(room_id, clean_text))

        # Clean up temp image files
        img_path = msg.get("image_path")
        if img_path:
            try:
                Path(img_path).unlink(missing_ok=True)
                log.debug("cleaned up temp image: %s", img_path)
            except Exception:
                pass

    # ------------------------------------------------------------------ #
    # Work summary footer                                                  #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _build_work_summary(result, elapsed_s: float) -> str | None:
        """Build a compact work summary footer showing tool calls and thinking."""
        from matrix_comms.claude_runner import ClaudeResult
        if not isinstance(result, ClaudeResult):
            return None

        parts = []
        tool_count = len(result.tool_calls) if result.tool_calls else 0
        has_thinking = result.thinking_seconds > 0.5

        # Skip footer if no tools and no thinking (simple text reply)
        if tool_count == 0 and not has_thinking:
            return None

        parts.append("───")

        # Thinking time
        if has_thinking:
            parts.append(f"💭 {result.thinking_seconds:.1f}s thinking")

        # Tool calls — compact list
        if result.tool_calls:
            # Group by tool name for compact display
            tool_groups: dict[str, int] = {}
            tool_details: list[str] = []
            for tc in result.tool_calls:
                tool_groups[tc.name] = tool_groups.get(tc.name, 0) + 1
                # Show summary for each call (already has emoji prefix)
                detail = tc.summary
                if tc.duration_s >= 1.0:
                    detail += f" ({tc.duration_s:.0f}s)"
                tool_details.append(detail)

            # Summary line
            group_strs = [f"{name} ×{count}" if count > 1 else name
                          for name, count in tool_groups.items()]
            parts.append(f"🔧 {tool_count} tool calls: {', '.join(group_strs)}")

            # Individual calls (cap at 15 to avoid flooding)
            if tool_count <= 15:
                for detail in tool_details:
                    parts.append(f"  {detail}")
            else:
                for detail in tool_details[:10]:
                    parts.append(f"  {detail}")
                parts.append(f"  _...and {tool_count - 10} more_")

        # Timing + tokens
        elapsed_str = f"{elapsed_s:.0f}s" if elapsed_s < 120 else f"{elapsed_s / 60:.1f}m"
        token_parts = []
        if result.input_tokens:
            token_parts.append(f"{result.input_tokens:,} in")
        if result.output_tokens:
            token_parts.append(f"{result.output_tokens:,} out")
        cost_str = f" · ${result.cost_usd:.4f}" if result.cost_usd else ""
        token_str = f" · {' / '.join(token_parts)}" if token_parts else ""
        parts.append(f"⏱ {elapsed_str}{token_str}{cost_str}")

        return "\n".join(parts)

    # ------------------------------------------------------------------ #
    # Session brief auto-write                                             #
    # ------------------------------------------------------------------ #

    async def _auto_write_brief(self, room_id: str, last_response: str) -> None:
        """Write session brief after each response for cross-spawn continuity."""
        try:
            # Mission = first non-empty line of the response, truncated
            mission_line = ""
            for line in last_response.splitlines():
                line = line.strip().lstrip("#").strip()
                if line and not line.startswith("_") and len(line) > 10:
                    mission_line = line[:120]
                    break
            if not mission_line:
                mission_line = "Ongoing conversation with Captain"

            # Context = last 2-3 meaningful lines
            lines = [l.strip() for l in last_response.splitlines() if l.strip()]
            context = " | ".join(lines[-3:])[:300] if lines else ""

            # Pending task titles
            pending = self.tasks.pending(self.crew_name)
            task_titles = [t.title for t in pending[:5]]

            await self.brief.write(
                self.client,
                room_id,
                mission=mission_line,
                context=context,
                pending_task_titles=task_titles,
            )
        except Exception as e:
            log.debug("auto_write_brief failed: %s", e)

    # ------------------------------------------------------------------ #
    # Matrix send helpers                                                  #
    # ------------------------------------------------------------------ #

    async def _send(self, text: str) -> str | None:
        """Send a plain markdown message. Returns event ID."""
        if not self._room_id:
            log.error("no room ID set, cannot send")
            return None
        html_body = md_to_matrix_html(text)
        content = {
            "msgtype": "m.text",
            "body": text,
            "format": "org.matrix.custom.html",
            "formatted_body": html_body,
        }
        resp = await self.client.room_send(
            self._room_id,
            "m.room.message",
            content,
        )
        if isinstance(resp, nio.RoomSendError):
            log.error("failed to send message: %s", resp.message)
            return None
        return resp.event_id

    async def _send_placeholder(self, text: str) -> str | None:
        """Send a placeholder message for streaming updates."""
        return await self._send(text)

    async def _update_message(self, event_id: str | None, text: str) -> None:
        """Edit an existing message (Matrix edit event). Falls back to new message."""
        if not self._room_id or not event_id:
            await self._send(text)
            return

        html_body = md_to_matrix_html(text)
        content = {
            "msgtype": "m.text",
            "body": f"* {text}",
            "m.new_content": {
                "msgtype": "m.text",
                "body": text,
                "format": "org.matrix.custom.html",
                "formatted_body": html_body,
            },
            "m.relates_to": {
                "rel_type": "m.replace",
                "event_id": event_id,
            },
        }
        resp = await self.client.room_send(self._room_id, "m.room.message", content)
        if isinstance(resp, nio.RoomSendError):
            log.warning("edit failed, sending new message: %s", resp.message)
            await self._send(text)

    async def _redact_message(self, event_id: str) -> None:
        """Delete (redact) a message from the room."""
        if not self._room_id or not event_id:
            return
        try:
            resp = await self.client.room_redact(self._room_id, event_id)
            if isinstance(resp, nio.RoomRedactError):
                log.warning("redact failed: %s", resp.message)
        except Exception as e:
            log.warning("redact error: %s", e)

    async def _send_file(self, path: str) -> None:
        """Upload and send a file to the room."""
        import io
        from pathlib import Path as P
        p = P(path)
        if not p.exists():
            log.warning("attachment not found: %s", path)
            await self._send(f"_(attachment not found: {path})_")
            return
        try:
            data = p.read_bytes()
            mime = "text/plain" if p.suffix in (".md", ".txt", ".log") else "application/octet-stream"
            buf = io.BytesIO(data)
            resp, _ = await self.client.upload(
                buf,
                content_type=mime,
                filename=p.name,
                filesize=len(data),
            )
            if isinstance(resp, nio.UploadError):
                log.error("upload failed: %s", resp.message)
                await self._send(f"_(failed to upload: {p.name})_")
                return
            content = {
                "msgtype": "m.file",
                "body": p.name,
                "url": resp.content_uri,
                "info": {"mimetype": mime, "size": len(data)},
            }
            await self.client.room_send(self._room_id, "m.room.message", content)
            log.info("sent file %s (%d bytes) to room", p.name, len(data))
        except Exception as e:
            log.error("file send error: %s", e)
            await self._send(f"_(error sending file: {p.name}: {e})_")

    async def _typing_loop(self, room_id: str) -> None:
        """Send typing indicator every 4 seconds while processing."""
        try:
            while True:
                await self.client.room_typing(room_id, typing_state=True, timeout=5000)
                await asyncio.sleep(4)
        except asyncio.CancelledError:
            try:
                await self.client.room_typing(room_id, typing_state=False)
            except Exception:
                pass  # client may be disconnected during shutdown
