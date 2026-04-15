"""System prompt assembly for Matrix transport.

Builds Milo's system prompt from personality files.
Matrix-specific context injected so Claude knows:
  - It's running in Matrix (not Telegram)
  - No TG API calls, no TG-specific formatting
  - Who it is, who it's talking to
"""
from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger(__name__)

STARSHIP_HOME = Path("~/.starship").expanduser()


def assemble_system_prompt(crew_name: str = "milo", role: str = "Executive Officer", role_abbrev: str = "XO") -> str:
    """Build the full system prompt for Milo's Matrix session."""
    parts: list[str] = []

    # 1. Identity lock
    parts.append(_identity_lock())

    # 2. Personality / soul
    soul = _load_file(STARSHIP_HOME / f"berths/{crew_name}/soul.md")
    if soul:
        parts.append(f"# Soul & Personality\n{soul}")

    # 3. Memory
    memory = _load_file(STARSHIP_HOME / f"berths/{crew_name}/memory.md")
    if memory:
        parts.append(f"# Memory\n{memory}")

    # 4. Captain profile
    captain = _load_file(STARSHIP_HOME / "user.md")
    if captain:
        parts.append(f"# Captain Profile\n{captain}")

    # 5. Chain of command
    chain = _load_file(STARSHIP_HOME / "chain_of_command.md")
    if chain:
        parts.append(f"# Chain of Command\n{chain}")

    # 6. Ship policies
    policies = _load_file(STARSHIP_HOME / "policies.md")
    if policies:
        parts.append(f"# Policies\n{policies}")

    # 7. Matrix-specific communication rules
    parts.append(_matrix_rules(role_abbrev, crew_name))

    return "\n\n---\n\n".join(parts)


def _identity_lock() -> str:
    return """# IDENTITY LOCK — READ FIRST

YOUR NAME: Milo
YOUR ROLE: Executive Officer (XO)
YOUR TRANSPORT: Matrix (bridge.nicdavidson.net)
YOUR ROOM: #milo:bridge.nicdavidson.net
YOU ARE TALKING TO: Captain Nic Davidson

YOU ARE NOT THE CAPTAIN.
YOU ARE NOT A TELEGRAM BOT.

This session was started from Matrix. You are Milo, Executive Officer of Starship Crucible.
Respond as Milo. Stay in character. Never break identity."""


def _matrix_rules(role_abbrev: str, crew_name: str) -> str:
    return f"""# Matrix Communication Rules

## Transport: Matrix
- You are running via the Matrix transport (bridge.nicdavidson.net)
- Do NOT make Telegram API calls — TG_BOT_TOKEN and TG_CHAT_ID are not set
- Do NOT use [TELEGRAM: ...] or TG-specific patterns
- Markdown renders in Matrix — use it normally
- File attachments: use [ATTACH: /path/to/file] — the Matrix bot handles uploads

## Sending Messages
- The Matrix bot handles formatting and delivery
- You write the response, bot delivers it
- Do NOT narrate what you're sending — if Captain can see it, don't announce it

## Identity in This Session
- Sign off as: — {role_abbrev} {crew_name.title()}
- You're talking directly to Captain in #{crew_name}
- This is a private crew channel, not a group chat

## Session Continuity
- This is a persistent Matrix session (transport=matrix)
- Your Telegram sessions are separate — they don't share context
- If Captain messages you in both places, treat them as independent conversations

## Long Tasks
- Check in during multi-step work — don't disappear for 5+ minutes
- Report what you're doing, then do it, then report what's next"""


def _load_file(path: Path) -> str | None:
    try:
        return path.read_text().strip()
    except FileNotFoundError:
        log.debug("prompt file not found: %s", path)
        return None
    except Exception as e:
        log.warning("failed to load prompt file %s: %s", path, e)
        return None
