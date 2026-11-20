"""SQLite Database Layer for Call Records

Uses aiosqlite for async compatibility with the FastAPI/Pipecat event loop.
Database file is stored at data/calls.db.
"""

import json
from datetime import datetime, timezone
from pathlib import Path

import aiosqlite
from loguru import logger


def _validate_columns(kwargs: dict, allowed: set) -> None:
    """Validate that all kwargs keys are in the allowed column set.

    Prevents SQL injection via dynamic column names in UPDATE queries.
    """
    invalid = set(kwargs.keys()) - allowed
    if invalid:
        raise ValueError(f"Invalid column(s): {invalid}. Allowed: {allowed}")

DB_DIR = Path(__file__).parent / "data"
DB_PATH = DB_DIR / "calls.db"


async def _enable_foreign_keys(db):
    """Enable SQLite foreign key enforcement for a connection."""
    await db.execute("PRAGMA foreign_keys = ON")


async def init_db():
    """Create all tables. Called once at server startup."""
    DB_DIR.mkdir(exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await _enable_foreign_keys(db)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS calls (
                id               TEXT PRIMARY KEY,
                caller_phone     TEXT,
                caller_name      TEXT,
                connected_at     TEXT,
                disconnected_at  TEXT,
                duration_seconds REAL,
                transcript       TEXT,
                recording_path   TEXT,
                handoff_requested INTEGER DEFAULT 0,
                handoff_reason   TEXT,
                topics           TEXT,
                status           TEXT DEFAULT 'active',
                created_at       TEXT DEFAULT (datetime('now'))
            )
        """)
        # Raw VoiceLink call-lifecycle webhooks, kept verbatim because the real
        # payload shape differs from VoiceLink's docs.
        await db.execute("""
            CREATE TABLE IF NOT EXISTS voicelink_events (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                event             TEXT,
                voicelink_call_id TEXT,
                outbound_queue_id INTEGER,
                payload           TEXT,
                received_at       TEXT DEFAULT (datetime('now'))
            )
        """)
        await db.commit()

    # Initialize chat tables (conversations + messages)
    from chat_db import init_chat_tables
    await init_chat_tables()

    # Initialize contacts table
    from contacts_db import init_contacts_table
    await init_contacts_table()

    # Initialize campaign tables
    from campaign_db import init_campaign_tables
    await init_campaign_tables()

    # Initialize AI call campaign tables (VoiceLink outbound)
    from call_campaign_db import init_call_campaign_tables
    await init_call_campaign_tables()
    from misuse import init_misuse_table
    await init_misuse_table()

    # Initialize orders table
    from orders_db import init_orders_table
    await init_orders_table()

    # Initialize push subscriptions table
    from push_notifications import init_push_table
    await init_push_table()

    # Run schema migrations for existing tables
    await _run_migrations(db_path=DB_PATH)

    logger.info(f"Database initialized at {DB_PATH}")


async def _run_migrations(db_path):
    """Add new columns to existing tables (safe if columns already exist)."""
    migrations = [
        ("conversations", "contact_id", "TEXT DEFAULT ''"),
        ("conversations", "campaign", "TEXT DEFAULT ''"),
        ("messages", "direction", "TEXT DEFAULT 'inbound'"),
        ("messages", "source", "TEXT DEFAULT 'ai'"),
        ("messages", "status", "TEXT DEFAULT ''"),
        ("messages", "media_key", "TEXT DEFAULT ''"),
        ("messages", "msg_type", "TEXT DEFAULT 'text'"),
        # Phone calls over VoiceLink share the calls table with WhatsApp calls
        ("calls", "channel", "TEXT DEFAULT 'whatsapp'"),
        ("calls", "direction", "TEXT DEFAULT 'inbound'"),
        ("calls", "voicelink_call_sid", "TEXT DEFAULT ''"),
        ("calls", "voicelink_recording_url", "TEXT DEFAULT ''"),
        ("calls", "hangup_reason", "TEXT DEFAULT ''"),
        ("calls", "transferred_to", "TEXT DEFAULT ''"),
        # Calls made by a person from the dashboard phone ('' = the AI handled it)
        ("calls", "handled_by", "TEXT DEFAULT ''"),
        ("calls", "staff_notes", "TEXT DEFAULT ''"),
    ]
    async with aiosqlite.connect(db_path) as db:
        for table, column, col_type in migrations:
            try:
                await db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_type}")
                logger.info(f"Migration: added {table}.{column}")
            except Exception:
                pass  # Column already exists
        await db.commit()


async def create_call_record(
    call_id: str,
    caller_phone: str,
    caller_name: str,
    connected_at: str,
    channel: str = "whatsapp",
    direction: str = "inbound",
    voicelink_call_sid: str = "",
):
    """Insert initial call record when call connects."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO calls (id, caller_phone, caller_name, connected_at, status, "
            "channel, direction, voicelink_call_sid) VALUES (?, ?, ?, ?, 'active', ?, ?, ?)",
            (call_id, caller_phone, caller_name, connected_at, channel, direction, voicelink_call_sid),
        )
        await db.commit()
    logger.debug(f"Call {call_id}: DB record created for {caller_phone}")


_CALLS_ALLOWED_COLUMNS = {
    "caller_phone", "caller_name", "connected_at", "disconnected_at",
    "duration_seconds", "transcript", "recording_path", "handoff_requested",
    "handoff_reason", "topics", "status",
    "voicelink_recording_url", "hangup_reason", "transferred_to",
    "handled_by", "staff_notes",
}


async def close_stale_active_calls() -> int:
    """Mark calls left 'active' by a restart or crash as expired.

    Called at startup, when no call can still be in progress — so every
    'active' row is a call whose finalize step never ran.
    """
    now = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            "UPDATE calls SET status = 'expired', disconnected_at = COALESCE(disconnected_at, ?) "
            "WHERE status = 'active'",
            (now,),
        )
        await db.commit()
        count = cursor.rowcount
    if count:
        logger.info(f"Closed {count} call record(s) left active by a restart")
    return count


async def complete_call_record(call_id: str, **kwargs):
    """Update call record when call ends. Accepts whitelisted columns as keyword arguments."""
    if not kwargs:
        return
    _validate_columns(kwargs, _CALLS_ALLOWED_COLUMNS)
    set_clause = ", ".join(f"{k} = ?" for k in kwargs)
    values = list(kwargs.values()) + [call_id]
    async with aiosqlite.connect(DB_PATH) as db:
        await _enable_foreign_keys(db)
        await db.execute(f"UPDATE calls SET {set_clause} WHERE id = ?", values)
        await db.commit()
    logger.debug(f"Call {call_id}: DB record updated")


async def update_call_by_voicelink_sid(voicelink_call_sid: str, **kwargs) -> int:
    """Attach VoiceLink webhook data (recording URL, hangup reason) to its call."""
    if not voicelink_call_sid or not kwargs:
        return 0
    _validate_columns(kwargs, _CALLS_ALLOWED_COLUMNS)
    set_clause = ", ".join(f"{k} = ?" for k in kwargs)
    values = list(kwargs.values()) + [voicelink_call_sid]
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            f"UPDATE calls SET {set_clause} WHERE voicelink_call_sid = ?", values
        )
        await db.commit()
        return cursor.rowcount


async def save_voicelink_event(
    event: str, voicelink_call_id: str | None, outbound_queue_id: int | None, payload: dict
):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO voicelink_events (event, voicelink_call_id, outbound_queue_id, payload) "
            "VALUES (?, ?, ?, ?)",
            (event, voicelink_call_id, outbound_queue_id, json.dumps(payload, ensure_ascii=False)),
        )
        await db.commit()


async def get_recent_voicelink_events(limit: int = 50) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM voicelink_events ORDER BY id DESC LIMIT ?", (limit,)
        ) as cursor:
            return [dict(r) for r in await cursor.fetchall()]


async def get_call(call_id: str) -> dict | None:
    """Retrieve a single call record by ID."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM calls WHERE id = ?", (call_id,)) as cursor:
            row = await cursor.fetchone()
            if not row:
                return None
            record = dict(row)
            # Parse JSON fields for API responses
            for field in ("transcript", "topics"):
                if record.get(field):
                    try:
                        record[field] = json.loads(record[field])
                    except (json.JSONDecodeError, TypeError):
                        logger.warning(f"Call {call_id}: failed to parse JSON field '{field}'")
            return record


async def get_recent_calls(limit: int = 50) -> list[dict]:
    """Get recent calls for dashboard/monitoring."""
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM calls ORDER BY created_at DESC LIMIT ?", (limit,)
        ) as cursor:
            rows = await cursor.fetchall()
            results = []
            for row in rows:
                record = dict(row)
                for field in ("transcript", "topics"):
                    if record.get(field):
                        try:
                            record[field] = json.loads(record[field])
                        except (json.JSONDecodeError, TypeError):
                            logger.warning(f"Call {record.get('id', '?')}: failed to parse JSON field '{field}'")
                results.append(record)
            return results


async def resolve_call(call_id: str):
    """Mark a call's handoff as resolved."""
    now = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE calls SET status = 'resolved' WHERE id = ?",
            (call_id,),
        )
        await db.commit()
    logger.info(f"Call {call_id} resolved")


async def delete_call(call_id: str) -> bool:
    """Delete a single call record by ID. Returns True if deleted."""
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute("DELETE FROM calls WHERE id = ?", (call_id,))
        await db.commit()
        deleted = cursor.rowcount > 0
    if deleted:
        logger.info(f"Call {call_id} deleted")
    return deleted


async def delete_calls_bulk(call_ids: list[str]) -> int:
    """Delete multiple call records. Returns count of deleted rows."""
    if not call_ids:
        return 0
    placeholders = ",".join("?" for _ in call_ids)
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute(
            f"DELETE FROM calls WHERE id IN ({placeholders})", call_ids
        )
        await db.commit()
        count = cursor.rowcount
    logger.info(f"Bulk deleted {count} call(s)")
    return count


async def get_stats() -> dict:
    """Get aggregate stats for the dashboard."""
    async with aiosqlite.connect(DB_PATH) as db:
        # Calls today
        async with db.execute(
            "SELECT COUNT(*) FROM calls WHERE date(created_at) = date('now')"
        ) as cursor:
            calls_today = (await cursor.fetchone())[0]

        # Avg call duration
        async with db.execute(
            "SELECT AVG(duration_seconds) FROM calls WHERE duration_seconds > 0"
        ) as cursor:
            avg_duration = (await cursor.fetchone())[0] or 0

        # Pending handoffs (calls)
        async with db.execute(
            "SELECT COUNT(*) FROM calls WHERE status = 'handoff_pending'"
        ) as cursor:
            call_handoffs = (await cursor.fetchone())[0]

        # Chats today
        async with db.execute(
            "SELECT COUNT(*) FROM conversations WHERE date(created_at) = date('now')"
        ) as cursor:
            chats_today = (await cursor.fetchone())[0]

        # Pending handoffs (chats)
        async with db.execute(
            "SELECT COUNT(*) FROM conversations WHERE status = 'handoff_pending'"
        ) as cursor:
            chat_handoffs = (await cursor.fetchone())[0]

        return {
            "calls_today": calls_today,
            "chats_today": chats_today,
            "pending_handoffs": call_handoffs + chat_handoffs,
            "avg_call_duration": round(avg_duration, 1),
        }
