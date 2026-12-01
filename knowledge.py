"""Knowledge Base Loader

Reads all markdown files from the knowledge/ directory and combines them
into a single context string for the AI agent's system prompt.

Uses in-memory caching with a 60-second TTL so docs can be updated via
the dashboard without restarting, while avoiding disk reads on every webhook.
"""

import os
import time
from pathlib import Path

from loguru import logger

KNOWLEDGE_DIR = Path(__file__).parent / "knowledge"

# Cache with TTL
_cache: dict = {"knowledge": {}, "prompts": {}, "timestamp": 0}  # knowledge: {selection: text}
_CACHE_TTL = 60  # seconds — re-read from disk at most once per minute


def knowledge_file_names() -> list[str]:
    """Knowledge documents (not prompt_* files), e.g. ['courses.md', 'general.md']."""
    if not KNOWLEDGE_DIR.exists():
        return []
    return [f.name for f in sorted(KNOWLEDGE_DIR.glob("*.md")) if not f.name.startswith("prompt_")]


def parse_knowledge_files(value) -> list[str]:
    """'a.md, b.md' or ['a.md'] -> ['a.md', 'b.md'] (blank entries dropped)."""
    if isinstance(value, (list, tuple)):
        items = value
    else:
        items = str(value or "").split(",")
    return [str(i).strip() for i in items if str(i).strip()]


def load_knowledge(files=None) -> str:
    """Load .md files from knowledge/ directory, excluding prompt_* files.

    Args:
        files: only these file names (list or comma-separated string), e.g. a
            campaign's chosen documents. Empty/None = every document. Names that
            no longer exist are skipped; if none are left, every document is used.

    Results are cached for 60 seconds to avoid disk reads on every webhook.

    Returns:
        Combined content of the knowledge documents.
    """
    now = time.time()
    if (now - _cache["timestamp"]) >= _CACHE_TTL:
        _cache["knowledge"] = {}
        _cache["timestamp"] = now
    # Cached per selection, so a campaign's chosen files never leak into other calls.
    key = ",".join(sorted(parse_knowledge_files(files)))
    if key in _cache["knowledge"]:
        return _cache["knowledge"][key]

    if not KNOWLEDGE_DIR.exists():
        logger.warning(f"Knowledge directory not found: {KNOWLEDGE_DIR}")
        return ""

    chosen = set(parse_knowledge_files(files))
    if chosen and not chosen & set(knowledge_file_names()):
        logger.warning(f"None of the chosen knowledge files exist ({sorted(chosen)}); using all")
        chosen = set()

    documents = []
    for md_file in sorted(KNOWLEDGE_DIR.glob("*.md")):
        # Skip prompt files — they are loaded separately via load_prompt()
        if md_file.name.startswith("prompt_"):
            continue
        if chosen and md_file.name not in chosen:
            continue
        try:
            content = md_file.read_text(encoding="utf-8").strip()
            if content:
                documents.append(f"--- {md_file.stem.upper()} ---\n{content}")
        except Exception as e:
            logger.error(f"Failed to read {md_file}: {e}")

    if not documents:
        logger.warning("No knowledge documents found")
        return ""

    combined = "\n\n".join(documents)
    _cache["knowledge"][key] = combined
    logger.info(f"Loaded {len(documents)} knowledge docs ({len(combined)} chars total)")
    return combined


def invalidate_cache():
    """Force knowledge to be reloaded on next call. Use after editing files."""
    _cache["knowledge"] = {}
    _cache["timestamp"] = 0
    _cache["prompts"] = {}


def load_prompt(name: str, default: str = "") -> str:
    """Load a prompt template from knowledge/prompt_{name}.md.

    Results are cached for 60 seconds.

    Args:
        name: Prompt name (e.g. 'voice', 'chatbot', 'followup').
        default: Fallback text if the file doesn't exist.

    Returns:
        Prompt template string with {placeholders} intact.
    """
    now = time.time()
    cached = _cache["prompts"].get(name)
    if cached and (now - cached["timestamp"]) < _CACHE_TTL:
        return cached["content"]

    prompt_file = KNOWLEDGE_DIR / f"prompt_{name}.md"
    if not prompt_file.exists():
        if default:
            return default
        logger.warning(f"Prompt file not found: {prompt_file}")
        return ""

    try:
        content = prompt_file.read_text(encoding="utf-8").strip()
        _cache["prompts"][name] = {"content": content, "timestamp": now}
        return content
    except Exception as e:
        logger.error(f"Failed to read prompt {prompt_file}: {e}")
        return default
