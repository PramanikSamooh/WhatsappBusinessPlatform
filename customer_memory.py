"""Customer memory for AI calls.

Before a call starts, gather what we already know about the person: their
recent WhatsApp messages, their last few calls (AI, staff, WhatsApp or phone)
and any campaign outcomes. The result is a short text block added to the AI's
instructions so it can pick up where things left off ("last time you asked
about the CFA batch...").

Kept small on purpose: every reply the AI makes re-reads its instructions, so
a long history would slow calls down and cost more.

CALL_CUSTOMER_MEMORY=false turns it off. CALL_MEMORY_DAYS sets how far back to
look (default 90).
"""

import json
import os
from datetime import datetime, timedelta, timezone

import aiosqlite
from loguru import logger

from db import DB_PATH

MEMORY_ENABLED = os.getenv("CALL_CUSTOMER_MEMORY", "true").strip().lower() not in ("false", "0", "no", "off")
MEMORY_DAYS = int(os.getenv("CALL_MEMORY_DAYS", "90") or 90)

MAX_MESSAGES = 12        # most recent WhatsApp messages
MAX_MESSAGE_CHARS = 250
MAX_CALLS = 3            # most recent finished calls
MAX_CALL_CHARS = 600     # per call, from the end of the conversation
MAX_TOTAL_CHARS = 4000

_IST = timezone(timedelta(hours=5, minutes=30))

MEMORY_RULE = """

WHAT WE ALREADY KNOW ABOUT THIS PERSON (their recent WhatsApp messages and earlier calls, newest last; today is {today}):
{memory}

How to use this:
- Use it to pick up where things left off and to avoid asking for things they already told us.
- Mention it only when it helps, briefly and naturally, e.g. "last time you asked about the weekend batch".
- Never read it out, never quote staff notes, and never say you have "records" or "notes" about them.
- If it conflicts with what they say now, go with what they say now. If it looks unrelated, ignore it."""


def _last10(phone: str) -> str:
    digits = "".join(c for c in (phone or "") if c.isdigit())
    return digits[-10:]


def _when(iso: str) -> str:
    """'12 Nov 2026, 4:05 pm' in IST, or '' if unparseable."""
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(_IST)
    return dt.strftime("%d %b %Y, %I:%M %p").lstrip("0").replace(" 0", " ").replace("AM", "am").replace("PM", "pm")


def _clip(text: str, limit: int) -> str:
    text = " ".join(str(text or "").split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _transcript_tail(raw: str, limit: int) -> str:
    """The end of a saved call transcript, as 'Them: ... / Us: ...'."""
    try:
        turns = json.loads(raw or "[]")
    except (TypeError, ValueError):
        return ""
    if not isinstance(turns, list):
        return ""
    parts = []
    for t in turns:
        if not isinstance(t, dict) or not str(t.get("content") or "").strip():
            continue
        who = "Them" if t.get("role") == "user" else "Us"
        parts.append(f"{who}: {' '.join(str(t['content']).split())}")
    text = " / ".join(parts)
    return text if len(text) <= limit else "…" + text[-(limit - 1):]


async def _recent_messages(db, last10: str, since: str) -> list[str]:
    async with db.execute(
        """SELECT m.role, m.content, m.created_at FROM messages m
           JOIN conversations c ON c.id = m.conversation_id
           WHERE substr(c.phone, -10) = ? AND m.created_at >= ?
           ORDER BY m.created_at DESC LIMIT ?""",
        (last10, since, MAX_MESSAGES),
    ) as cur:
        rows = await cur.fetchall()
    lines = []
    for row in reversed(rows):
        content = str(row["content"] or "").strip()
        if not content:
            continue
        who = "Them" if row["role"] == "user" else "Us"
        lines.append(f"- {_when(row['created_at'])} {who}: {_clip(content, MAX_MESSAGE_CHARS)}")
    return lines


async def _recent_calls(db, last10: str, since: str, exclude_call_id: str) -> list[str]:
    async with db.execute(
        """SELECT c.id, c.connected_at, c.created_at, c.duration_seconds, c.transcript, c.topics,
                  c.channel, c.direction, c.handled_by, c.staff_notes, c.status,
                  r.outcome, r.outcome_details, k.name AS campaign_name
           FROM calls c
           LEFT JOIN call_campaign_recipients r ON r.call_id = c.id AND r.call_id != ''
           LEFT JOIN call_campaigns k ON k.id = r.campaign_id
           WHERE substr(c.caller_phone, -10) = ? AND c.id != ? AND c.status != 'active'
             AND COALESCE(c.connected_at, c.created_at) >= ?
           ORDER BY COALESCE(c.connected_at, c.created_at) DESC LIMIT ?""",
        (last10, exclude_call_id or "", since, MAX_CALLS),
    ) as cur:
        rows = await cur.fetchall()
    lines = []
    for row in reversed(rows):
        kind = "WhatsApp call" if (row["channel"] or "whatsapp") == "whatsapp" else "phone call"
        who = f"with staff ({row['handled_by']})" if row["handled_by"] else "with the AI"
        direction = "we called them" if row["direction"] == "outbound" else "they called us"
        head = f"- {_when(row['connected_at'] or row['created_at'])}: {kind} {who}, {direction}"
        if row["duration_seconds"]:
            head += f", {max(1, round(float(row['duration_seconds']) / 60))} min"
        extras = []
        if row["campaign_name"]:
            extras.append(f"campaign \"{row['campaign_name']}\"")
        if row["outcome"]:
            outcome = row["outcome"]
            try:
                details = json.loads(row["outcome_details"] or "{}")
            except (TypeError, ValueError):
                details = {}
            if isinstance(details, dict) and details:
                outcome += " (" + _clip("; ".join(f"{k}: {v}" for k, v in details.items() if v), 200) + ")"
            extras.append(f"result: {outcome}")
        try:
            topics = json.loads(row["topics"] or "[]")
        except (TypeError, ValueError):
            topics = []
        if isinstance(topics, list) and topics:
            extras.append("topics: " + ", ".join(str(t) for t in topics[:5]))
        if extras:
            head += " — " + "; ".join(extras)
        lines.append(head)
        tail = _transcript_tail(row["transcript"], MAX_CALL_CHARS)
        if tail:
            lines.append(f"  Conversation: {tail}")
        if row["staff_notes"]:
            lines.append(f"  Staff notes: {_clip(row['staff_notes'], 300)}")
    return lines


async def build_customer_memory(phone: str, exclude_call_id: str = "") -> str:
    """Text block about this person for the AI's instructions ('' if nothing known)."""
    last10 = _last10(phone)
    if not MEMORY_ENABLED or len(last10) != 10:
        return ""
    since = (datetime.now(timezone.utc) - timedelta(days=MEMORY_DAYS)).isoformat()
    try:
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            calls = await _recent_calls(db, last10, since, exclude_call_id)
            messages = await _recent_messages(db, last10, since)
    except Exception as e:  # never let memory stop a call
        logger.warning(f"Customer memory for {phone} unavailable: {e}")
        return ""
    sections = []
    if calls:
        sections.append("Earlier calls:\n" + "\n".join(calls))
    if messages:
        sections.append("Recent WhatsApp messages:\n" + "\n".join(messages))
    if not sections:
        return ""
    memory = "\n\n".join(sections)
    if len(memory) > MAX_TOTAL_CHARS:
        memory = "…" + memory[-(MAX_TOTAL_CHARS - 1):]
    logger.info(f"Customer memory for {phone}: {len(calls)} call lines, {len(messages)} messages, {len(memory)} chars")
    today = datetime.now(_IST).strftime("%A %d %b %Y")
    return MEMORY_RULE.format(memory=memory, today=today)
