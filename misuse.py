"""Misuse list — callers who used the AI line for things unrelated to the business

On every AI call (WhatsApp and phone, inbound and outbound) the AI only helps
with the business. If a caller keeps asking for unrelated things (jokes,
stories, writing emails or essays, general knowledge, homework, chatting to
pass time) after one polite reminder, or is abusive or clearly wasting the
line, the AI says one short polite closing line, calls flag_misuse and hangs
up. The number then goes on this list, and AI calls from it are not answered
until staff remove it (dashboard: Calls tab -> Misuse list).

Separate from the do-not-call list (people who don't want our calls) and from
blocked contacts (CRM stage 'blocked').
"""

from datetime import datetime, timezone

import aiosqlite
from loguru import logger
from pipecat.adapters.schemas.function_schema import FunctionSchema

from db import DB_PATH

MISUSE_RULE = """

STAY ON TOPIC (protects this line from misuse):
- Only help with matters related to {business}: its courses, events, services, timings, fees and the knowledge given to you.
- If the caller asks for something unrelated (a joke, story, song or poem, writing an email, letter, essay or code, general knowledge, homework, or chatting to pass time), say once, politely, that you can only help with {business} matters, and ask how you can help with that.
- If they ask for unrelated things again after that reminder, or they are abusive, or clearly testing or wasting the line, say one short polite closing line (for example: "I can only help with {business} matters. Thank you for calling, goodbye."), then call flag_misuse with a short reason, then call end_call.
- One off-topic remark from a genuine caller is not misuse: steer back to how you can help.
"""

flag_misuse_function = FunctionSchema(
    name="flag_misuse",
    description=(
        "Report that the caller is misusing the line (kept asking for unrelated things after a "
        "polite reminder, or abusive, or clearly wasting time). Call it after your short closing "
        "line and before end_call. Their number will no longer reach the AI."
    ),
    properties={
        "reason": {
            "type": "string",
            "description": "Short reason, e.g. 'kept asking for jokes after a reminder'",
        },
    },
    required=["reason"],
)


def normalize(phone: str) -> str:
    """91XXXXXXXXXX for Indian numbers (as WhatsApp ids and VoiceLink calls use); digits otherwise."""
    digits = "".join(c for c in str(phone or "") if c.isdigit())
    if len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) == 10:
        digits = "91" + digits
    return digits


async def init_misuse_table():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS misuse_list (
                phone       TEXT PRIMARY KEY,
                reason      TEXT DEFAULT '',
                source      TEXT DEFAULT '',
                call_id     TEXT DEFAULT '',
                created_at  TEXT DEFAULT (datetime('now'))
            )
        """)
        await db.commit()


async def add_to_misuse_list(phone: str, reason: str = "", source: str = "", call_id: str = "") -> bool:
    phone = normalize(phone)
    if not phone:
        return False
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR REPLACE INTO misuse_list (phone, reason, source, call_id, created_at) VALUES (?, ?, ?, ?, ?)",
            (phone, reason[:300], source[:100], call_id, datetime.now(timezone.utc).isoformat()),
        )
        await db.commit()
    logger.info(f"Misuse list: added {phone} ({reason or 'no reason'})")
    return True


async def remove_from_misuse_list(phone: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cursor = await db.execute("DELETE FROM misuse_list WHERE phone = ?", (normalize(phone),))
        await db.commit()
        return cursor.rowcount > 0


async def is_on_misuse_list(phone: str) -> bool:
    if not phone:
        return False
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM misuse_list WHERE phone = ?", (normalize(phone),)) as cursor:
            return await cursor.fetchone() is not None


async def list_misuse(limit: int = 1000) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM misuse_list ORDER BY created_at DESC LIMIT ?", (limit,)
        ) as cursor:
            return [dict(r) for r in await cursor.fetchall()]
