"""Crew registry for Matrix transport.

Maps Matrix user IDs to crew identity. Milo is the sole AI crew member.
Transport identity (Matrix vs Telegram) is preserved here so sessions
never bleed across transports.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class CrewMember:
    matrix_id: str          # @milo:bridge.nicdavidson.net
    name: str               # Milo
    role: str               # XO
    role_abbrev: str        # XO
    is_captain: bool        # True for @nic
    bot_account: bool       # True for AI-controlled accounts (milo)
    room_id: str | None     # The ONE room this crew member operates in


@dataclass(frozen=True)
class Captain:
    matrix_id: str
    name: str


# === CREW REGISTRY ===

CAPTAIN = Captain(
    matrix_id="@nic:bridge.nicdavidson.net",
    name="Nic",
)

# Room aliases → room IDs are resolved at runtime (see bot.py)
ROOM_ALIASES = {
    "milo":     "#milo:bridge.nicdavidson.net",
    "alerts":   "#alerts:bridge.nicdavidson.net",
}

# Milo is the only bot crew member
MILO = CrewMember(
    matrix_id="@milo:bridge.nicdavidson.net",
    name="Milo",
    role="Executive Officer",
    role_abbrev="XO",
    is_captain=False,
    bot_account=True,
    room_id=None,  # resolved at runtime from #milo alias
)

BOT_CREW: list[CrewMember] = [MILO]


def get_bot_crew(matrix_id: str) -> Optional[CrewMember]:
    """Look up a bot crew member by Matrix ID."""
    for member in BOT_CREW:
        if member.matrix_id == matrix_id:
            return member
    return None


def is_captain(matrix_id: str) -> bool:
    return matrix_id == CAPTAIN.matrix_id


def is_authorized_sender(matrix_id: str) -> bool:
    """True if this sender is authorized to interact with Milo.
    Only the Captain talks to Milo. No cross-talk, no system accounts.
    """
    return is_captain(matrix_id)
