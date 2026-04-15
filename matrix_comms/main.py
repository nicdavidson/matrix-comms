"""Starship Matrix Communications — entry point.

Runs the Matrix bot as Milo (XO). Single-entity architecture.

Usage:
    starship-matrix

Environment (from ~/.starship/.env or system env):
    MATRIX_HOMESERVER        — https://bridge.nicdavidson.net
    MATRIX_MILO_PASSWORD     — Milo's Matrix account password
    CLAUDE_CLI_PATH          — /usr/bin/claude
    MATRIX_MAX_TURNS         — default 25
    MATRIX_TIMEOUT_S         — default 300
    MATRIX_STREAMING_INTERVAL_S — default 1.0
"""
from __future__ import annotations

import asyncio
import fcntl
import logging
import os
import sys
from pathlib import Path
from typing import IO

from dotenv import load_dotenv

# ------------------------------------------------------------------ #
# Env + paths                                                          #
# ------------------------------------------------------------------ #

STARSHIP_HOME = Path(os.environ.get("STARSHIP_HOME", Path.home() / ".starship"))
load_dotenv(STARSHIP_HOME / ".env")

# ------------------------------------------------------------------ #
# Logging                                                              #
# ------------------------------------------------------------------ #

(STARSHIP_HOME / "matrix-comms").mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(STARSHIP_HOME / "matrix-comms" / "matrix-comms.log", mode="a"),
    ],
)
log = logging.getLogger("matrix_comms")

# Suppress noisy nio debug logs
logging.getLogger("nio").setLevel(logging.WARNING)
logging.getLogger("aiohttp").setLevel(logging.WARNING)


# ------------------------------------------------------------------ #
# Config                                                               #
# ------------------------------------------------------------------ #

def _require(key: str) -> str:
    val = os.environ.get(key)
    if not val:
        log.error("Required env var not set: %s", key)
        sys.exit(1)
    return val


def _get_config() -> dict:
    return {
        "homeserver":           os.environ.get("MATRIX_HOMESERVER", "https://bridge.nicdavidson.net"),
        "password":             _require("MATRIX_MILO_PASSWORD"),
        "claude_cli_path":      os.environ.get("CLAUDE_CLI_PATH", "claude"),
        "max_turns":            int(os.environ.get("MATRIX_MAX_TURNS", "25")),
        "timeout_s":            float(os.environ.get("MATRIX_TIMEOUT_S", "300")),
        "streaming_interval_s": float(os.environ.get("MATRIX_STREAMING_INTERVAL_S", "1.0")),
    }


# ------------------------------------------------------------------ #
# PID lock — one instance only                                         #
# ------------------------------------------------------------------ #

_PID_FILE = STARSHIP_HOME / "matrix-comms-milo.pid"


def _acquire_pid_lock() -> "IO[str]":
    pid_file = open(_PID_FILE, "w")
    try:
        fcntl.flock(pid_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log.error("Another matrix-comms instance is running (pid lock held). Exiting.")
        sys.exit(1)
    pid_file.write(str(os.getpid()))
    pid_file.flush()
    # Keep the file open to hold the lock for the lifetime of the process
    return pid_file


# ------------------------------------------------------------------ #
# Main                                                                 #
# ------------------------------------------------------------------ #

def main() -> None:
    # Ensure log dir exists before logging starts
    (STARSHIP_HOME / "matrix-comms").mkdir(parents=True, exist_ok=True)

    pid_lock = _acquire_pid_lock()
    log.info("=== Starship Matrix Comms starting — Milo ===")

    config = _get_config()

    from .crew import MILO
    from .prompt import assemble_system_prompt
    from .bot import MatrixBot

    system_prompt = assemble_system_prompt()

    sessions_db = STARSHIP_HOME / "matrix-comms" / "sessions-milo.db"

    bot = MatrixBot(
        homeserver=config["homeserver"],
        matrix_id=MILO.matrix_id,
        password=config["password"],
        crew_name="milo",
        role_abbrev="XO",
        starship_home=STARSHIP_HOME,
        claude_cli_path=config["claude_cli_path"],
        max_turns=config["max_turns"],
        timeout_s=config["timeout_s"],
        system_prompt=system_prompt,
        sessions_db=sessions_db,
        streaming_interval_s=config["streaming_interval_s"],
    )
    bot._role = MILO.role

    log.info("Starting Matrix bot as %s", MILO.matrix_id)

    try:
        asyncio.run(bot.start())
    except KeyboardInterrupt:
        log.info("Shutdown requested")
    finally:
        try:
            pid_lock.close()
            _PID_FILE.unlink()
        except Exception:
            pass
        log.info("=== Starship Matrix Comms stopped ===")


if __name__ == "__main__":
    main()
