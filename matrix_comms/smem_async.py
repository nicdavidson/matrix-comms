"""Async semantic memory client for Matrix bot.

Lightweight async wrapper around the smem HTTP API.
Uses aiohttp for non-blocking queries during message handling.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from pathlib import Path

import aiohttp

log = logging.getLogger(__name__)

SERVICE_URL = "http://localhost:8765"
USAGE_LOG = Path("/home/captain/.starship/logs/smem_usage.jsonl")


def _log_usage(action: str, collection: str, latency_ms: float, **extra):
    """Append usage entry to the smem usage log (sync, fast)."""
    try:
        USAGE_LOG.parent.mkdir(parents=True, exist_ok=True)
        entry = {
            "ts": datetime.now().isoformat(),
            "action": action,
            "collection": collection,
            "latency_ms": round(latency_ms, 1),
            "caller": "matrix-bot",
            "session": "matrix",
            **extra,
        }
        with open(USAGE_LOG, "a") as f:
            f.write(json.dumps(entry, default=str) + "\n")
    except Exception:
        pass


async def query(question: str, collection: str = "memory_ship",
                top_k: int = 5, timeout: float = 8.0,
                rerank: bool = True) -> list[dict]:
    """Query semantic memory. Returns list of result dicts."""
    t0 = time.time()
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{SERVICE_URL}/query",
                json={"query": question, "collection": collection, "top_k": top_k,
                      "rerank": rerank},
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as resp:
                latency = (time.time() - t0) * 1000
                data = await resp.json()
                results = data.get("results", [])
                _log_usage("query", collection, latency,
                           question=question[:200], result_count=len(results),
                           top_distance=results[0]["distance"] if results else None)
                return results
    except Exception as e:
        latency = (time.time() - t0) * 1000
        _log_usage("query", collection, latency, error=str(e), question=question[:200])
        log.warning("smem query failed: %s", e)
        return []


async def query_all(question: str, collections: list[str] | None = None,
                    top_k: int = 5, timeout: float = 10.0,
                    rerank: bool = True) -> list[dict]:
    """Query across multiple collections, merge results by distance with source diversity."""
    if collections is None:
        collections = ["memory_ship", "memory_milo"]

    all_results = []
    t0 = time.time()
    async with aiohttp.ClientSession() as session:
        for col in collections:
            try:
                async with session.post(
                    f"{SERVICE_URL}/query",
                    json={"query": question, "collection": col, "top_k": top_k,
                          "rerank": rerank},
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as resp:
                    data = await resp.json()
                    for result in data.get("results", []):
                        result["collection"] = col
                        all_results.append(result)
            except Exception:
                pass

    latency = (time.time() - t0) * 1000
    all_results.sort(key=lambda x: x.get("distance", 999))

    # Cross-collection source diversity penalty
    col_counts: dict[str, int] = {}
    for r in all_results:
        col = r.get("collection", "unknown")
        count = col_counts.get(col, 0)
        if count > 0:
            r["_adj"] = r.get("distance", 999) / (0.85 ** count)
        else:
            r["_adj"] = r.get("distance", 999)
        col_counts[col] = count + 1
    all_results.sort(key=lambda x: x.get("_adj", 999))
    for r in all_results:
        r.pop("_adj", None)

    merged = all_results[:top_k]

    _log_usage("query_all", ",".join(collections), latency,
               question=question[:200], result_count=len(merged),
               top_distance=merged[0]["distance"] if merged else None)
    return merged


async def write(content: str, collection: str = "memory_milo",
                topic: str = "general", tags: list[str] | None = None,
                timeout: float = 10.0) -> str | None:
    """Write to semantic memory. Returns document ID on success."""
    meta = {"type": "lesson", "topic": topic}
    if tags:
        meta["tags"] = ",".join(tags)

    t0 = time.time()
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{SERVICE_URL}/ingest",
                json={"content": content, "collection": collection, "metadata": meta},
                timeout=aiohttp.ClientTimeout(total=timeout),
            ) as resp:
                latency = (time.time() - t0) * 1000
                data = await resp.json()
                doc_id = data.get("document_id")
                _log_usage("write", collection, latency,
                           content_len=len(content), topic=topic, doc_id=doc_id)
                return doc_id
    except Exception as e:
        latency = (time.time() - t0) * 1000
        _log_usage("write", collection, latency, error=str(e), content_len=len(content))
        log.warning("smem write failed: %s", e)
        return None


def format_memory_context(results: list[dict], max_chars: int = 2000) -> str:
    """Format smem results into a context string for the system prompt."""
    if not results:
        return ""

    snippets = []
    total = 0
    for r in results:
        content = r.get("content", "").strip()
        dist = r.get("distance", 1.0)
        col = r.get("collection", "")
        if content and dist < 0.85 and len(content) > 30:
            snippet = content[:400]
            if total + len(snippet) > max_chars:
                break
            col_label = f" [{col}]" if col else ""
            snippets.append(f"- {snippet}{col_label}")
            total += len(snippet)

    if not snippets:
        return ""

    return "## Semantic Memory (relevant context)\n" + "\n\n".join(snippets)
