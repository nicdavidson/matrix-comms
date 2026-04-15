"""Claude CLI integration for Matrix transport.

Same proven pattern as comms/claude.py — spawn claude CLI as subprocess,
parse stream-json events, return result. Kept separate so Matrix transport
can evolve independently from Telegram.

Transport context is injected into the subprocess environment so Claude
knows where it's running and can behave accordingly (no TG-specific
formatting, no TG API calls from within Matrix sessions).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from dataclasses import dataclass
from typing import Callable, Awaitable

log = logging.getLogger(__name__)


class ClaudeError(Exception):
    """Non-zero exit from the claude CLI."""


class RateLimitError(Exception):
    """Claude API rate-limit (429)."""


class OverloadedError(Exception):
    """Claude API overloaded (529) or internal server error (500)."""


class SessionNotFoundError(Exception):
    """Requested session does not exist."""


@dataclass
class ToolCall:
    """Record of a single tool invocation."""
    name: str
    summary: str
    start_time: float = 0.0
    duration_s: float = 0.0


@dataclass
class ClaudeResult:
    text: str
    session_id: str
    model: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    cache_creation_tokens: int = 0
    cache_read_tokens: int = 0
    cost_usd: float | None = None
    num_turns: int = 0
    tool_calls: list[ToolCall] | None = None
    thinking_seconds: float = 0.0


async def spawn_claude(
    prompt: str,
    session_id: str,
    resume: bool,
    claude_cli_path: str,
    max_turns: int,
    timeout_s: float,
    system_prompt: str | None = None,
    model_name: str | None = None,
    crew_name: str | None = None,
    on_delta: Callable[[str], Awaitable[None]] | None = None,
    on_tool_delta: Callable[[str], Awaitable[None]] | None = None,
    on_proc: Callable[["asyncio.subprocess.Process"], None] | None = None,
) -> ClaudeResult:
    """Spawn the claude CLI and parse its stream-json output."""

    cmd: list[str] = [
        claude_cli_path,
        "-p", prompt,
        "--output-format", "stream-json",
        "--verbose",
        "--dangerously-skip-permissions",
        "--max-turns", str(max_turns),
    ]

    if model_name:
        cmd.extend(["--model", model_name])

    if resume:
        cmd.extend(["--resume", session_id])
        if system_prompt:
            cmd.extend(["--append-system-prompt", system_prompt])
    elif system_prompt:
        cmd.extend(["--system-prompt", system_prompt])

    log.info("spawning claude (session=%s, model=%s)", session_id[:8], model_name or "default")

    # Clean env: strip Claude Code SDK vars, inject transport context
    clean_env = {
        k: v for k, v in os.environ.items()
        if not k.startswith("CLAUDECODE") and not k.startswith("CLAUDE_CODE")
        and k != "CLAUDE_AGENT_SDK_VERSION"
    }
    # Transport identity — Claude Code can read these to know where it's running
    clean_env["STARSHIP_TRANSPORT"] = "matrix"
    clean_env["STARSHIP_TRANSPORT_ROOM"] = crew_name or "milo"
    # Explicitly unset TG vars so Matrix sessions don't accidentally fire TG API calls
    clean_env.pop("TG_CHAT_ID", None)
    clean_env.pop("TG_BOT_TOKEN", None)

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=clean_env,
        limit=10 * 1024 * 1024,
        start_new_session=True,  # own process group so SIGKILL on cancel hits all children
    )
    if on_proc:
        on_proc(proc)

    accumulated: list[str] = []
    saw_deltas = False
    result_text: str | None = None
    result_session_id: str = session_id
    usage_model: str = model_name or ""
    usage_input_tokens: int = 0
    usage_output_tokens: int = 0
    usage_cache_creation: int = 0
    usage_cache_read: int = 0
    result_cost_usd: float | None = None
    result_num_turns: int = 0
    last_event_time = time.monotonic()
    # Thinking + tool call tracking
    tool_calls_log: list[ToolCall] = []
    thinking_start: float = 0.0
    thinking_total: float = 0.0
    in_thinking: bool = False
    current_tool_start: float = 0.0

    async def _read_stdout() -> None:
        nonlocal saw_deltas, result_text, result_session_id
        nonlocal usage_model, usage_input_tokens, usage_output_tokens
        nonlocal usage_cache_creation, usage_cache_read, result_cost_usd, result_num_turns
        nonlocal last_event_time
        nonlocal thinking_start, thinking_total, in_thinking

        assert proc.stdout is not None
        while True:
            try:
                raw_line = await proc.stdout.readline()
            except ValueError:
                log.warning("skipped oversized stream-json line")
                last_event_time = time.monotonic()
                continue
            if not raw_line:
                break

            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            last_event_time = time.monotonic()

            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue

            etype = event.get("type")
            # DEBUG: log event types and content block types
            if etype == "assistant":
                msg = event.get("message", {})
                block_types = [b.get("type") for b in msg.get("content", [])]
                log.info("stream event: type=assistant blocks=%s", block_types)
            elif etype not in ("content_block_delta",):
                log.info("stream event: type=%s", etype)

            if etype == "content_block_start":
                block = event.get("content_block", {})
                btype = block.get("type")
                if btype == "tool_use":
                    tool_name = block.get("name", "unknown")
                    tool_input = block.get("input", {})
                    tool_desc = f"🔧 {tool_name}"
                    if "description" in tool_input:
                        tool_desc += f": {tool_input['description']}"
                    elif "file_path" in tool_input:
                        tool_desc += f" → {tool_input['file_path']}"
                    elif "command" in tool_input:
                        cmd_str = tool_input['command'][:80]
                        tool_desc += f" → `{cmd_str}`"
                    elif "pattern" in tool_input:
                        tool_desc += f" → /{tool_input['pattern'][:40]}/"
                    tool_desc += "\n"
                    accumulated.append(tool_desc)
                    current_tool_start = time.monotonic()
                    tool_calls_log.append(ToolCall(
                        name=tool_name,
                        summary=tool_desc.strip(),
                        start_time=current_tool_start,
                    ))
                    cb = on_tool_delta or on_delta
                    if cb:
                        await cb(tool_desc)
                elif btype == "thinking":
                    if not in_thinking:
                        in_thinking = True
                        thinking_start = time.monotonic()

            elif etype == "content_block_stop":
                # Close timing on current tool call
                if tool_calls_log and tool_calls_log[-1].duration_s == 0.0:
                    tool_calls_log[-1].duration_s = time.monotonic() - tool_calls_log[-1].start_time
                # Close thinking block
                if in_thinking:
                    thinking_total += time.monotonic() - thinking_start
                    in_thinking = False

            elif etype == "content_block_delta":
                delta = event.get("delta", {})
                dtype = delta.get("type")
                if dtype == "text_delta":
                    text = delta.get("text", "")
                    if text:
                        saw_deltas = True
                        accumulated.append(text)
                        if on_delta:
                            await on_delta(text)
                elif dtype == "thinking_delta":
                    # Keep thinking timer alive but don't accumulate text
                    pass

            elif etype == "assistant":
                message = event.get("message", {})
                usage = message.get("usage", {})
                if usage:
                    usage_input_tokens += usage.get("input_tokens", 0)
                    usage_output_tokens += usage.get("output_tokens", 0)
                    usage_cache_creation += usage.get("cache_creation_input_tokens", 0)
                    usage_cache_read += usage.get("cache_read_input_tokens", 0)
                if message.get("model"):
                    usage_model = message["model"]
                for block in message.get("content", []):
                    btype = block.get("type")
                    if btype == "text":
                        text = block.get("text", "")
                        if text and not saw_deltas:
                            accumulated.append(text)
                            if on_delta:
                                await on_delta(text)
                    elif btype == "tool_use":
                        tool_name = block.get("name", "unknown")
                        tool_input = block.get("input", {})
                        tool_desc = f"🔧 {tool_name}"
                        if isinstance(tool_input, dict):
                            if "description" in tool_input:
                                tool_desc += f": {tool_input['description']}"
                            elif "file_path" in tool_input:
                                tool_desc += f" → {tool_input['file_path']}"
                            elif "command" in tool_input:
                                tool_desc += f" → `{str(tool_input['command'])[:80]}`"
                            elif "pattern" in tool_input:
                                tool_desc += f" → /{tool_input['pattern'][:40]}/"
                        tool_calls_log.append(ToolCall(
                            name=tool_name,
                            summary=tool_desc,
                            start_time=time.monotonic(),
                        ))
                    elif btype == "thinking":
                        # Track thinking time from thinking blocks
                        thinking_text = block.get("thinking", "")
                        if thinking_text and not in_thinking:
                            # Estimate: ~50 chars/sec thinking speed
                            thinking_total += max(1.0, len(thinking_text) / 50.0)

            elif etype == "result":
                result_text = event.get("result", "")
                result_session_id = event.get("session_id", session_id)
                result_cost_usd = event.get("cost_usd")
                result_num_turns = event.get("num_turns", 0)

    async def _read_with_idle_timeout() -> bool:
        read_task = asyncio.create_task(_read_stdout())
        try:
            while not read_task.done():
                idle = time.monotonic() - last_event_time
                remaining = timeout_s - idle
                if remaining <= 0:
                    read_task.cancel()
                    try:
                        await read_task
                    except asyncio.CancelledError:
                        pass
                    return True
                try:
                    await asyncio.wait_for(asyncio.shield(read_task), timeout=min(remaining, 5.0))
                except asyncio.TimeoutError:
                    continue
            return False
        except Exception:
            read_task.cancel()
            raise

    timed_out = await _read_with_idle_timeout()

    if timed_out:
        log.warning("claude idle-timed out after %ss", timeout_s)
        try:
            proc.send_signal(signal.SIGTERM)
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    if not timed_out:
        await proc.wait()

    stderr_text = ""
    if proc.stderr:
        try:
            stderr_bytes = await asyncio.wait_for(proc.stderr.read(), timeout=2.0)
            stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
        except asyncio.TimeoutError:
            pass

    if stderr_text:
        log.warning("claude stderr (exit=%s): %s", proc.returncode, stderr_text[:300])

    if timed_out:
        partial = "".join(accumulated)
        if partial.strip():
            partial += f"\n\n_(timed out after {int(timeout_s)}s)_"
        else:
            partial = f"_(timed out after {int(timeout_s)}s with no response)_"
        return ClaudeResult(text=partial, session_id=result_session_id, model=usage_model,
                            input_tokens=usage_input_tokens, output_tokens=usage_output_tokens,
                            cache_creation_tokens=usage_cache_creation, cache_read_tokens=usage_cache_read,
                            cost_usd=result_cost_usd, num_turns=result_num_turns,
                            tool_calls=tool_calls_log or None, thinking_seconds=thinking_total)

    if proc.returncode != 0:
        stderr_lower = stderr_text.lower()
        # Also check accumulated text for API errors that came through stdout
        accumulated_text = "".join(accumulated).lower()
        if "rate limit" in stderr_lower or "429" in stderr_lower:
            raise RateLimitError(stderr_text or "Rate limited")
        if "529" in stderr_lower or "529" in accumulated_text or "overloaded" in stderr_lower:
            raise OverloadedError(stderr_text or "API overloaded (529)")
        if "500" in accumulated_text and "internal server error" in accumulated_text:
            raise OverloadedError(f"API 500: {stderr_text or 'Internal server error'}")
        if "session" in stderr_lower and "not found" in stderr_lower:
            raise SessionNotFoundError(stderr_text)
        if proc.returncode == 1 and not stderr_text and resume:
            raise SessionNotFoundError("session likely expired (exit 1, no stderr)")
        raise ClaudeError(f"claude exited {proc.returncode}: {stderr_text or 'no error output'}")

    final_text = result_text if result_text else "".join(accumulated)
    return ClaudeResult(
        text=final_text,
        session_id=result_session_id,
        model=usage_model,
        input_tokens=usage_input_tokens,
        output_tokens=usage_output_tokens,
        cache_creation_tokens=usage_cache_creation,
        cache_read_tokens=usage_cache_read,
        cost_usd=result_cost_usd,
        num_turns=result_num_turns,
        tool_calls=tool_calls_log or None,
        thinking_seconds=thinking_total,
    )
