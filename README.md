# matrix-comms

Run an AI agent (Claude, or any CLI-based LLM) as a Matrix bot with streaming responses, session management, room history context, and automatic error recovery.

Built for real daily use, not demos. This bot handles the messy parts of running an AI agent over chat: session persistence across restarts, streaming edits so you see responses in real-time, automatic retry on API errors with conversation history injection so context isn't lost, and a task/brief system for multi-session continuity.

## Features

- **Streaming responses** — Progressive message edits via Matrix `m.replace`, with typing indicators and heartbeat during tool execution
- **Session management** — Named sessions, auto-rotation on stale sessions, resume across bot restarts
- **Room history injection** — On new sessions or error recovery, pulls recent room messages and injects as context so the AI doesn't lose the thread
- **Error recovery** — API 500s, 529s, and rate limits trigger automatic retry with backoff and session rotation
- **Semantic memory** — Optional integration with an embedding service for cross-session context (queries on session start and per-message)
- **Task queue** — Assign tasks via `!task`, track with `!tasks`, complete with `!done`
- **Session briefs** — Auto-generated summaries stored in Matrix room state for continuity
- **Image support** — Send images in chat, downloaded and passed to Claude's vision
- **Work summaries** — Footer on each response showing tool calls, thinking time, token usage, and cost

## Architecture

```
Matrix Room ←→ MatrixBot ←→ Claude CLI (subprocess)
                  ↕              ↕
            Session DB     Stream-JSON parser
            Task Queue     Tool call tracking
            Room History   Thinking time tracking
            Smem Client    Token/cost logging
```

The bot spawns Claude Code CLI as a subprocess per message, parsing its `stream-json` output for real-time streaming. Sessions are tracked in SQLite and resumed via `--resume` flag.

## Quick Start

```bash
# Clone and install
pip install -e .

# Set environment variables
export MATRIX_HOMESERVER=https://your-homeserver.example.com
export MATRIX_MILO_PASSWORD=your-bot-password

# Run
starship-matrix
```

## Configuration

All config via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `MATRIX_HOMESERVER` | `https://bridge.nicdavidson.net` | Matrix homeserver URL |
| `MATRIX_MILO_PASSWORD` | *required* | Bot account password |
| `MATRIX_MAX_TURNS` | `25` | Max tool-use turns per message |
| `MATRIX_TIMEOUT_S` | `300` | Idle timeout for Claude subprocess |
| `MATRIX_STREAMING_INTERVAL_S` | `1.0` | Minimum seconds between streaming edits |

## Commands

| Command | Description |
|---------|-------------|
| `!new` | Start a fresh conversation |
| `!retry` | Re-send the last prompt |
| `!status` | Show current session info |
| `!model [name]` | Show/change model (claude, sonnet, opus, haiku) |
| `!session [name]` | Switch or create named sessions |
| `!cancel` | Kill running Claude process |
| `!history [N]` | Show last N messages from room (default 20) |
| `!task [title]` | Create a task |
| `!tasks [all]` | List pending tasks |
| `!done [id]` | Mark a task complete |
| `!brief` | Show/set session brief |
| `!thinking` | Ship status overview |

## Room History & Error Recovery

The killer feature. When the AI loses context (API error, session expiry, bot restart), the bot:

1. Pulls the last 20 messages from the Matrix room via `room_messages()`
2. Filters out streaming artifacts, thinking spinners, and edit noise
3. Formats the conversation as context and injects it into the new session's system prompt
4. Retries the user's message in the fresh session

This means a 500 error doesn't kill the conversation — the bot recovers with full context of what was being discussed.

## Semantic Memory (Optional)

If you have a semantic memory service running (BGE embeddings + ChromaDB), the bot queries it:
- **On session start** — pulls relevant prior context
- **Per message** — queries based on the user's prompt text
- Results are prepended to the prompt as `<semantic-memory>` blocks

Configure via the `smem_async` module pointing at your embedding service.

## Requirements

- Python 3.11+
- `matrix-nio` (Matrix client library)
- Claude Code CLI (`claude`) in PATH
- A Matrix homeserver with a bot account

## License

MIT
