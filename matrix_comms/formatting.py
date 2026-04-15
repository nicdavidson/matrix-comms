"""Matrix message formatting.

Matrix supports a subset of HTML via the m.room.message formatted_body field.
Different enough from Telegram HTML that it gets its own formatter.
"""
from __future__ import annotations

import html
import re


def md_to_matrix_html(text: str) -> str:
    """Convert Markdown to Matrix-compatible HTML (formatted_body)."""
    try:
        # Extract and protect code blocks before escaping
        code_blocks: list[str] = []

        def _stash_code_block(m: re.Match) -> str:
            lang = m.group(1) or ""
            code = m.group(2).strip("\n")
            escaped_code = html.escape(code)
            if lang:
                tag = f'<pre><code class="language-{lang}">{escaped_code}</code></pre>'
            else:
                tag = f"<pre><code>{escaped_code}</code></pre>"
            placeholder = f"\x00CODE{len(code_blocks)}\x00"
            code_blocks.append(tag)
            return placeholder

        text = re.sub(r"```(\w*)\n(.*?)```", _stash_code_block, text, flags=re.DOTALL)

        # Escape HTML in the remaining text
        result = html.escape(text)

        # Inline code (escape content)
        result = re.sub(r"`([^`]+)`", lambda m: f"<code>{html.escape(m.group(1))}</code>", result)

        # Bold
        result = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", result, flags=re.DOTALL)

        # Italic
        result = re.sub(r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"<em>\1</em>", result)

        # Strikethrough
        result = re.sub(r"~~(.+?)~~", r"<del>\1</del>", result)

        # Horizontal rules
        result = re.sub(r"^---+$", "─────────────────", result, flags=re.MULTILINE)

        # Process line by line for headers and lists
        lines = result.split("\n")
        output: list[str] = []
        list_type: str | None = None  # "ul" or "ol"

        for line in lines:
            # Headers
            h_match = re.match(r"^(#{1,3})\s+(.+)$", line)
            if h_match:
                if list_type:
                    output.append(f"</{list_type}>")
                    list_type = None
                level = len(h_match.group(1))
                tag = f"h{level}"
                output.append(f"<{tag}>{h_match.group(2)}</{tag}>")
                continue

            # Bullet lists (- or * at start)
            li_match = re.match(r"^[-*]\s+(.+)$", line)
            if li_match:
                if list_type != "ul":
                    if list_type:
                        output.append(f"</{list_type}>")
                    output.append("<ul>")
                    list_type = "ul"
                output.append(f"<li>{li_match.group(1)}</li>")
                continue

            # Numbered lists
            num_match = re.match(r"^\d+\.\s+(.+)$", line)
            if num_match:
                if list_type != "ol":
                    if list_type:
                        output.append(f"</{list_type}>")
                    output.append("<ol>")
                    list_type = "ol"
                output.append(f"<li>{num_match.group(1)}</li>")
                continue

            # Close list on blank line or non-list content
            if list_type and line.strip() == "":
                output.append(f"</{list_type}>")
                list_type = None

            output.append(line)

        if list_type:
            output.append(f"</{list_type}>")

        # Join with <br> for newlines (Matrix needs explicit breaks)
        result = "<br>".join(output)

        # Restore code blocks
        for i, block in enumerate(code_blocks):
            result = result.replace(f"\x00CODE{i}\x00", block)

        # Clean up excessive breaks (3+ in a row → 2)
        result = re.sub(r"(<br>){3,}", "<br><br>", result)

        return result
    except Exception:
        return html.escape(text)


def extract_attachments(text: str) -> tuple[str, list[str]]:
    """Extract [ATTACH: /path/to/file] markers from text.

    Returns cleaned text and list of file paths.
    """
    pattern = r"\[ATTACH:\s*([^\]]+)\]"
    paths = [m.strip() for m in re.findall(pattern, text)]
    cleaned = re.sub(pattern, "", text).strip()
    return cleaned, paths


def split_message(text: str, max_len: int = 16000) -> list[str]:
    """Split message into chunks. Matrix limit is 65535 bytes but 16k is sane."""
    if len(text) <= max_len:
        return [text]
    chunks: list[str] = []
    while text:
        if len(text) <= max_len:
            chunks.append(text)
            break
        split_at = text.rfind("\n", 0, max_len)
        if split_at == -1:
            split_at = text.rfind(" ", 0, max_len)
        if split_at == -1 or split_at == 0:
            split_at = max_len
        chunks.append(text[:split_at])
        text = text[split_at:].lstrip("\n ")
    return chunks


def format_crew_header(name: str, role_abbrev: str) -> str:
    """Crew designation header for Matrix messages."""
    return f"[{role_abbrev} {name}]"
