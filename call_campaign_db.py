r"""Call Campaign Database Layer

AI outbound phone-call campaigns over VoiceLink: a list of people the AI
calls about a purpose (a birthday, an admissions follow-up, a donation
appeal, ...), several at a time up to the campaign's channel limit.

Recipient lifecycle:
    pending -> dialing -> in_call -> completed
                       \-> no_answer / busy / failed   (retried until max_attempts)
                                    \-> callback        (re-dialed at the time they asked for)
    pending -> skipped   (on the do-not-call list, or not allowed in test mode)

Each answered call also records an outcome (call_scripts.OUTCOMES) with
details, and "do_not_call" outcomes go on a list every campaign honours.
"""

import asyncio
import json
from datetime import datetime, timedelta, timezone

import aiosqlite
from loguru import logger

from db import DB_PATH, _enable_foreign_keys, _validate_columns
from utils import generate_id

VALID_STATUSES = ("draft", "running", "paused", "completed", "failed")

# Recipient states that mean "a call attempt is in progress".
ACTIVE_RECIPIENT_STATUSES = ("dialing", "in_call")
# Recipient states that may be retried if attempts remain.
RETRYABLE_RECIPIENT_STATUSES = ("no_answer", "busy", "failed")
# A callback the person asked for is made even after the attempts run out, up to this many more.
CALLBACK_EXTRA_ATTEMPTS = 2

# Columns added after the first release (ALTER TABLE, safe to re-run).
_MIGRATIONS = [
    ("call_campaigns", "campaign_type", "TEXT DEFAULT 'custom'"),
    ("call_campaigns", "language", "TEXT DEFAULT 'hindi'"),
    ("call_campaigns", "max_parallel", "INTEGER DEFAULT 1"),
    ("call_campaigns", "max_call_seconds", "INTEGER DEFAULT 240"),
    ("call_campaigns", "followup_on", "TEXT DEFAULT ''"),  # comma-separated outcomes; '' = everyone reached
    ("call_campaigns", "knowledge_files", "TEXT DEFAULT ''"),  # comma-separated knowledge docs; '' = all
    ("call_campaign_recipients", "variables", "TEXT DEFAULT '{}'"),
    ("call_campaign_recipients", "outcome", "TEXT DEFAULT ''"),
    ("call_campaign_recipients", "outcome_details", "TEXT DEFAULT '{}'"),
]


async def init_call_campaign_tables():
    async with aiosqlite.connect(DB_PATH) as db:
        await _enable_foreign_keys(db)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS call_campaigns (
                id                  TEXT PRIMARY KEY,
                name                TEXT NOT NULL,
                purpose             TEXT NOT NULL,
                brief               TEXT DEFAULT '',
                followup_template   TEXT DEFAULT '',
                status              TEXT DEFAULT 'draft',
                max_attempts        INTEGER DEFAULT 2,
                retry_gap_minutes   INTEGER DEFAULT 60,
                call_window_start   TEXT DEFAULT '10:00',
                call_window_end     TEXT DEFAULT '19:00',
                last_error          TEXT DEFAULT '',
                started_at          TEXT,
                completed_at        TEXT,
                created_at          TEXT DEFAULT (datetime('now'))
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS call_campaign_recipients (
                id                TEXT PRIMARY KEY,
                campaign_id       TEXT NOT NULL,
                phone             TEXT NOT NULL,
                name              TEXT DEFAULT '',
                status            TEXT DEFAULT 'pending',
                attempts          INTEGER DEFAULT 0,
                last_attempt_at   TEXT,
                next_attempt_at   TEXT,
                outbound_queue_id INTEGER,
                call_id           TEXT DEFAULT '',
                duration_seconds  REAL DEFAULT 0,
                handoff_requested INTEGER DEFAULT 0,
                hangup_reason     TEXT DEFAULT '',
                error_message     TEXT DEFAULT '',
                created_at        TEXT DEFAULT (datetime('now')),
                FOREIGN KEY (campaign_id) REFERENCES call_campaigns(id),
                UNIQUE(campaign_id, phone)
            )
        """)
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_call_recipients_campaign "
            "ON call_campaign_recipients(campaign_id, status)"
        )
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_call_recipients_queue "
            "ON call_campaign_recipients(outbound_queue_id)"
        )
        await db.execute("""
            CREATE TABLE IF NOT EXISTS do_not_call (
                phone       TEXT PRIMARY KEY,
                reason      TEXT DEFAULT '',
                source      TEXT DEFAULT '',
                created_at  TEXT DEFAULT (datetime('now'))
            )
        """)
        for table, column, col_type in _MIGRATIONS:
            try:
                await db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_type}")
                logger.info(f"Migration: added {table}.{column}")
            except Exception:
                pass  # column already exists
        await db.commit()
    logger.info("Call campaign tables initialized")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# --- Campaign CRUD ---


async def create_call_campaign(
    name: str,
    purpose: str,
    brief: str = "",
    followup_template: str = "",
    max_attempts: int = 2,
    retry_gap_minutes: int = 60,
    call_window_start: str = "10:00",
    call_window_end: str = "19:00",
    campaign_type: str = "custom",
    language: str = "hindi",
    max_parallel: int = 1,
    max_call_seconds: int = 240,
    followup_on: str = "",
    knowledge_files: str = "",
) -> dict:
    campaign_id = generate_id()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO call_campaigns (id, name, purpose, brief, followup_template,
               max_attempts, retry_gap_minutes, call_window_start, call_window_end,
               campaign_type, language, max_parallel, max_call_seconds, followup_on, knowledge_files,
               created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (campaign_id, name, purpose, brief, followup_template, max_attempts,
             retry_gap_minutes, call_window_start, call_window_end, campaign_type, language,
             max_parallel, max_call_seconds, followup_on, knowledge_files, _now()),
        )
        await db.commit()
    logger.info(f"Call campaign created: {campaign_id} ({name})")
    return await get_call_campaign(campaign_id)


async def get_call_campaign(campaign_id: str) -> dict | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM call_campaigns WHERE id = ?", (campaign_id,)) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None


async def list_call_campaigns(limit: int = 100, status: str = "") -> list[dict]:
    query = "SELECT * FROM call_campaigns"
    params: list = []
    if status in VALID_STATUSES:
        query += " WHERE status = ?"
        params.append(status)
    query += " ORDER BY created_at DESC LIMIT ?"
    params.append(limit)
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(query, params) as cursor:
            campaigns = [dict(r) for r in await cursor.fetchall()]
    for c in campaigns:
        c["recipient_stats"] = await get_call_recipient_stats(c["id"])
    return campaigns


_CAMPAIGN_ALLOWED_COLUMNS = {
    "name", "purpose", "brief", "followup_template", "status", "max_attempts",
    "retry_gap_minutes", "call_window_start", "call_window_end", "last_error",
    "started_at", "completed_at", "campaign_type", "language", "max_parallel",
    "max_call_seconds", "followup_on", "knowledge_files",
}


async def update_call_campaign(campaign_id: str, **kwargs) -> dict | None:
    if kwargs:
        _validate_columns(kwargs, _CAMPAIGN_ALLOWED_COLUMNS)
        set_clause = ", ".join(f"{k} = ?" for k in kwargs)
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                f"UPDATE call_campaigns SET {set_clause} WHERE id = ?",
                [*kwargs.values(), campaign_id],
            )
            await db.commit()
    return await get_call_campaign(campaign_id)


async def delete_call_campaign(campaign_id: str) -> bool:
    campaign = await get_call_campaign(campaign_id)
    if not campaign:
        return False
    if campaign["status"] == "running":
        raise ValueError("Cannot delete a running campaign. Pause it first.")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM call_campaign_recipients WHERE campaign_id = ?", (campaign_id,))
        await db.execute("DELETE FROM call_campaigns WHERE id = ?", (campaign_id,))
        await db.commit()
    logger.info(f"Call campaign deleted: {campaign_id}")
    return True


# --- Recipients ---


def normalize_indian_phone(raw: str) -> str:
    """Return 91XXXXXXXXXX, or '' if it isn't a valid Indian mobile/landline number."""
    digits = "".join(c for c in str(raw or "") if c.isdigit())
    if len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) == 10:
        digits = "91" + digits
    return digits if len(digits) == 12 and digits.startswith("91") else ""


async def add_call_recipients(campaign_id: str, records: list[dict]) -> dict:
    """Add recipients ({phone, name, ...}); dedupes by phone within the campaign.

    Any other keys (course, city, last_donation, ...) are kept as the person's
    details, which the AI can use on the call. Numbers on the do-not-call list
    are left out.
    """
    added = duplicate = invalid = blocked = 0
    async with aiosqlite.connect(DB_PATH) as db:
        existing = set()
        async with db.execute(
            "SELECT phone FROM call_campaign_recipients WHERE campaign_id = ?", (campaign_id,)
        ) as cursor:
            async for row in cursor:
                existing.add(row[0])
        async with db.execute("SELECT phone FROM do_not_call") as cursor:
            do_not_call = {row[0] async for row in cursor}

        for record in records:
            phone = normalize_indian_phone(record.get("phone", ""))
            if not phone:
                invalid += 1
                continue
            if phone in do_not_call:
                blocked += 1
                continue
            if phone in existing:
                duplicate += 1
                continue
            variables = {
                str(k).strip(): str(v).strip()
                for k, v in record.items()
                if k not in ("phone", "name") and str(k).strip() and v is not None and str(v).strip()
            }
            await db.execute(
                "INSERT INTO call_campaign_recipients (id, campaign_id, phone, name, variables) "
                "VALUES (?, ?, ?, ?, ?)",
                (generate_id(), campaign_id, phone, str(record.get("name", "")).strip(),
                 json.dumps(variables, ensure_ascii=False)),
            )
            existing.add(phone)
            added += 1
        await db.commit()
    logger.info(
        f"Call campaign {campaign_id}: added {added} recipients "
        f"({duplicate} dup, {invalid} invalid, {blocked} on do-not-call list)"
    )
    return {"added": added, "duplicate": duplicate, "invalid": invalid, "do_not_call": blocked}


async def get_call_recipient(recipient_id: str) -> dict | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM call_campaign_recipients WHERE id = ?", (recipient_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None


async def get_call_recipient_by_queue_id(outbound_queue_id: int) -> dict | None:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM call_campaign_recipients WHERE outbound_queue_id = ?", (outbound_queue_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None


# Several workers per campaign claim recipients; one lock keeps two of them
# from claiming the same person (the app runs as a single process).
_claim_lock = asyncio.Lock()


async def claim_next_call_recipient(campaign_id: str, max_attempts: int) -> tuple[dict | None, str | None]:
    """Claim who to call next and mark them 'dialing' (counting the attempt).

    Returns (recipient, None) if someone is due now, (None, earliest_retry_iso)
    if only future retries or callbacks remain, or (None, None) if nobody is left.
    """
    now = _now()
    placeholders = ",".join("?" for _ in RETRYABLE_RECIPIENT_STATUSES)
    due_clause = (
        f"campaign_id = ? AND ((status IN ({placeholders}) AND attempts < ?) "
        f"OR (status = 'callback' AND attempts < ?))"
    )
    due_params = (campaign_id, *RETRYABLE_RECIPIENT_STATUSES, max_attempts,
                  max_attempts + CALLBACK_EXTRA_ATTEMPTS)
    async with _claim_lock, aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM call_campaign_recipients WHERE campaign_id = ? AND status = 'pending' "
            "ORDER BY created_at ASC LIMIT 1",
            (campaign_id,),
        ) as cursor:
            row = await cursor.fetchone()
        if row is None:
            async with db.execute(
                f"SELECT * FROM call_campaign_recipients WHERE {due_clause} "
                f"AND (next_attempt_at IS NULL OR next_attempt_at <= ?) "
                f"ORDER BY next_attempt_at ASC LIMIT 1",
                (*due_params, now),
            ) as cursor:
                row = await cursor.fetchone()
        if row is None:
            async with db.execute(
                f"SELECT MIN(next_attempt_at) FROM call_campaign_recipients WHERE {due_clause}",
                due_params,
            ) as cursor:
                (retry_at,) = await cursor.fetchone()
            return None, retry_at

        recipient = dict(row)
        recipient["attempts"] = (recipient.get("attempts") or 0) + 1
        await db.execute(
            "UPDATE call_campaign_recipients SET status = 'dialing', attempts = ?, "
            "last_attempt_at = ?, error_message = '', hangup_reason = '' WHERE id = ?",
            (recipient["attempts"], now, recipient["id"]),
        )
        await db.commit()
        recipient["status"] = "dialing"
        return recipient, None


async def count_active_call_recipients(campaign_id: str) -> int:
    """People in this campaign with a call attempt in progress."""
    placeholders = ",".join("?" for _ in ACTIVE_RECIPIENT_STATUSES)
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            f"SELECT COUNT(*) FROM call_campaign_recipients WHERE campaign_id = ? "
            f"AND status IN ({placeholders})",
            (campaign_id, *ACTIVE_RECIPIENT_STATUSES),
        ) as cursor:
            (count,) = await cursor.fetchone()
    return count


_RECIPIENT_ALLOWED_COLUMNS = {
    "status", "attempts", "last_attempt_at", "next_attempt_at", "outbound_queue_id",
    "call_id", "duration_seconds", "handoff_requested", "hangup_reason", "error_message",
    "outcome", "outcome_details",
}


async def update_call_recipient(recipient_id: str, **kwargs):
    if not kwargs:
        return
    _validate_columns(kwargs, _RECIPIENT_ALLOWED_COLUMNS)
    set_clause = ", ".join(f"{k} = ?" for k in kwargs)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            f"UPDATE call_campaign_recipients SET {set_clause} WHERE id = ?",
            [*kwargs.values(), recipient_id],
        )
        await db.commit()


async def mark_attempt_unanswered(recipient_id: str, status: str, retry_gap_minutes: int, reason: str = ""):
    """Record a no_answer/busy/failed attempt and schedule the retry time."""
    next_at = (datetime.now(timezone.utc) + timedelta(minutes=retry_gap_minutes)).isoformat()
    await update_call_recipient(
        recipient_id, status=status, next_attempt_at=next_at,
        **({"hangup_reason": reason} if reason else {}),
    )


async def reset_interrupted_recipients(campaign_id: str | None = None):
    """After a restart, attempts that were mid-call can't be resumed — count them as unanswered.

    With no campaign_id, applies to every campaign (used at startup).
    """
    placeholders = ",".join("?" for _ in ACTIVE_RECIPIENT_STATUSES)
    query = (
        f"UPDATE call_campaign_recipients SET status = 'no_answer', "
        f"hangup_reason = 'interrupted by server restart' "
        f"WHERE status IN ({placeholders})"
    )
    params: list = list(ACTIVE_RECIPIENT_STATUSES)
    if campaign_id:
        query += " AND campaign_id = ?"
        params.append(campaign_id)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(query, params)
        await db.commit()


async def get_call_recipient_stats(campaign_id: str) -> dict:
    """Counts by status, plus outcomes, talk minutes and how many were reached."""
    stats = {
        "total": 0, "pending": 0, "dialing": 0, "in_call": 0, "completed": 0,
        "no_answer": 0, "busy": 0, "failed": 0, "callback": 0, "skipped": 0, "handoff": 0,
        "outcomes": {}, "minutes": 0.0, "attempted": 0, "reached": 0,
    }
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT status, COUNT(*), SUM(handoff_requested), SUM(duration_seconds), "
            "SUM(attempts > 0) FROM call_campaign_recipients WHERE campaign_id = ? GROUP BY status",
            (campaign_id,),
        ) as cursor:
            async for status, count, handoffs, seconds, attempted in cursor:
                if status in stats:
                    stats[status] = count
                stats["total"] += count
                stats["handoff"] += handoffs or 0
                stats["minutes"] += (seconds or 0) / 60
                stats["attempted"] += attempted or 0
        async with db.execute(
            "SELECT outcome, COUNT(*) FROM call_campaign_recipients "
            "WHERE campaign_id = ? AND outcome != '' GROUP BY outcome",
            (campaign_id,),
        ) as cursor:
            async for outcome, count in cursor:
                stats["outcomes"][outcome] = count
    # Reached = someone spoke with the AI (not just an answering machine or silence).
    stats["reached"] = sum(
        n for o, n in stats["outcomes"].items() if o not in ("machine", "no_response")
    )
    stats["minutes"] = round(stats["minutes"], 1)
    return stats


async def list_call_recipients(campaign_id: str, limit: int = 200, offset: int = 0) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM call_campaign_recipients WHERE campaign_id = ? "
            "ORDER BY created_at ASC LIMIT ? OFFSET ?",
            (campaign_id, limit, offset),
        ) as cursor:
            return [dict(r) for r in await cursor.fetchall()]


async def export_call_campaign_results(campaign_id: str) -> list[dict]:
    """One row per person: status, outcome and its details flattened, then their own details."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT phone, name, status, outcome, outcome_details, attempts, last_attempt_at, "
            "next_attempt_at, duration_seconds, handoff_requested, hangup_reason, error_message, "
            "call_id, variables "
            "FROM call_campaign_recipients WHERE campaign_id = ? ORDER BY created_at ASC",
            (campaign_id,),
        ) as cursor:
            rows = [dict(r) for r in await cursor.fetchall()]
    for row in rows:
        details = _json_dict(row.pop("outcome_details"))
        for key in ("callback_at", "interest", "amount", "notes"):
            row[key] = details.get(key, "")
        row.update({f"detail_{k}": v for k, v in _json_dict(row.pop("variables")).items()})
    return rows


def _json_dict(value) -> dict:
    try:
        parsed = json.loads(value or "{}")
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


# --- Do-not-call list (honoured by every campaign and one-off AI calls) ---


async def add_do_not_call(phone: str, reason: str = "", source: str = "") -> bool:
    phone = normalize_indian_phone(phone)
    if not phone:
        return False
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO do_not_call (phone, reason, source, created_at) VALUES (?, ?, ?, ?)",
            (phone, reason[:200], source[:100], _now()),
        )
        # Anyone still waiting to be called in any campaign is taken off the list.
        await db.execute(
            "UPDATE call_campaign_recipients SET status = 'skipped', hangup_reason = 'on do-not-call list' "
            "WHERE phone = ? AND status IN ('pending', 'no_answer', 'busy', 'failed', 'callback')",
            (phone,),
        )
        await db.commit()
    logger.info(f"Do-not-call: added {phone} ({reason or 'no reason'})")
    return True


async def remove_do_not_call(phone: str) -> bool:
    phone = normalize_indian_phone(phone)
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute("DELETE FROM do_not_call WHERE phone = ?", (phone,))
        await db.commit()
        return cursor.rowcount > 0


async def is_do_not_call(phone: str) -> bool:
    phone = normalize_indian_phone(phone)
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM do_not_call WHERE phone = ?", (phone,)) as cursor:
            return await cursor.fetchone() is not None


async def list_do_not_call(limit: int = 1000) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM do_not_call ORDER BY created_at DESC LIMIT ?", (limit,)
        ) as cursor:
            return [dict(r) for r in await cursor.fetchall()]


def parse_custom_parameters(value) -> dict:
    """VoiceLink may hand custom parameters back as a dict or a JSON string."""
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}
