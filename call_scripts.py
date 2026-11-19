"""Outbound call scripts: campaign types, call outcomes and call-handling rules

Every outbound AI call follows the same handling rules (confirm the person,
callbacks, do-not-call, answering machines, honesty about being an AI). A call
campaign also has a type that sets the AI's goal and which outcomes it may
record. The business-specific wording (event details, causes, courses) lives
in each campaign's brief, edited in the dashboard.

The AI records how a call went with the record_outcome tool, before its
goodbye. voicelink_bot.py stores that on the campaign recipient.
"""

from datetime import datetime, timedelta, timezone

from pipecat.adapters.schemas.function_schema import FunctionSchema

IST = timezone(timedelta(hours=5, minutes=30))

# outcome -> when the AI should record it
OUTCOMES = {
    "greeted": "the greeting or message was delivered to the right person",
    "interested": "they want to know more, join, register or be contacted",
    "pledged": "they agreed to donate (record the amount if they said one)",
    "callback": "they asked to be called at another time, or want a person to call",
    "not_interested": "they clearly declined",
    "already_done": "they have already enrolled, registered or donated",
    "wrong_number": "this is not the person, and they do not know them",
    "do_not_call": "they asked not to be called again",
    "machine": "a voicemail, IVR menu or recorded announcement answered",
    "no_response": "nobody spoke on the line",
    "other": "none of the above",
}

# Outcomes that mean no human conversation took place: retried like a missed call.
UNREACHED_OUTCOMES = ("machine", "no_response")
# Outcomes that never get a WhatsApp follow-up.
NO_FOLLOWUP_OUTCOMES = ("wrong_number", "do_not_call", "machine", "no_response")

_COMMON = ("callback", "wrong_number", "do_not_call", "machine", "other")

CAMPAIGN_TYPES = {
    "custom": {
        "label": "Custom",
        "outcomes": tuple(o for o in OUTCOMES if o != "no_response"),
        "goal": "Achieve the purpose of the call, using the call brief.",
        "purpose": "",
        "brief": "",
    },
    "birthday": {
        "label": "Birthday greeting",
        "outcomes": ("greeted", *_COMMON),
        "goal": (
            "Wish {name} a very happy birthday on behalf of {business}. Keep it warm, personal "
            "and under a minute. Do not sell, ask for anything or bring up other topics. If they "
            "ask something, help briefly from the knowledge. Record greeted once you have wished them."
        ),
        "purpose": "wish them a happy birthday",
        "brief": "Who is wishing them: ...\nA short blessing or message to include: ...",
    },
    "lead": {
        "label": "Lead / admissions",
        "outcomes": ("interested", "not_interested", "already_done", *_COMMON),
        "goal": (
            "Find out whether {name} is interested in what the call brief offers. Ask at most three "
            "short questions to understand their need (which course or topic, when they want to "
            "start, what they do now). If they are interested, tell them a counsellor will call and "
            "the details will come on WhatsApp, and record interested with the course or topic in "
            "'interest'. Never pressure them; accept a no politely."
        ),
        "purpose": "follow up on their interest in our courses",
        "brief": (
            "Courses on offer: ...\nNext batch dates: ...\nFees and payment options: ...\n"
            "Mode (online / classroom), duration: ...\nCommon questions and answers: ..."
        ),
    },
    "donation": {
        "label": "Donation appeal",
        "outcomes": ("pledged", "interested", "not_interested", "already_done", *_COMMON),
        "goal": (
            "Share the cause described in the call brief and ask, gently and only once, whether "
            "{name} would like to contribute. Never insist after a no. Never ask for card, bank or "
            "UPI details on the call; say a secure payment link will come on WhatsApp. If they "
            "agree, confirm the amount and the cause, then record pledged with 'amount' and the "
            "cause in 'interest'. If they want details first, record interested."
        ),
        "purpose": "share an update on our seva work and invite their support",
        "brief": (
            "Cause / project: ...\nWhat the donation will do: ...\nSuggested amounts: ...\n"
            "Tax benefit (80G): ...\nHow payment works: a secure link on WhatsApp after the call"
        ),
    },
}

LANGUAGES = {
    "hindi": "Open the call in simple Hindi.",
    "english": "Open the call in simple English.",
    "hinglish": "Open the call in natural Hinglish (Hindi with common English words).",
}


def outcome_function(campaign_type: str) -> FunctionSchema:
    """The record_outcome tool, limited to the outcomes this campaign type uses."""
    allowed = CAMPAIGN_TYPES.get(campaign_type, CAMPAIGN_TYPES["custom"])["outcomes"]
    return FunctionSchema(
        name="record_outcome",
        description=(
            "Record how this call went. Call it exactly once, before your goodbye. Outcomes: "
            + "; ".join(f"{o} = {OUTCOMES[o]}" for o in allowed)
        ),
        properties={
            "outcome": {"type": "string", "enum": list(allowed)},
            "callback_at": {
                "type": "string",
                "description": "For callback: the agreed time in IST as YYYY-MM-DD HH:MM",
            },
            "interest": {
                "type": "string",
                "description": "Course, topic or cause they are interested in or pledged to",
            },
            "amount": {"type": "number", "description": "Pledged amount in rupees, if any"},
            "notes": {"type": "string", "description": "One short line on anything staff should know"},
        },
        required=["outcome"],
    )


def call_rules(
    name: str,
    business: str,
    language: str,
    max_call_seconds: int,
    campaign_type: str | None,
    details: dict | None = None,
) -> str:
    """Handling rules appended to every outbound call's system prompt.

    campaign_type None = a one-off call (no outcome tool to record with).
    """
    now = datetime.now(IST)
    who = name or "the person"
    lines = [
        "",
        "CALL HANDLING (follow these rules on this call):",
        f"- It is {now:%A, %d %B %Y, %H:%M} IST now.",
        f"- {LANGUAGES.get(language, LANGUAGES['hindi'])} Then reply in whatever language they use.",
        f"- Start by confirming you are speaking with {who}. If someone else answered, ask whether "
        f"{who} is available or when to call back. If they do not know {who}, apologise and end.",
        "- If they are busy, driving or it is a bad time, ask when to call back, repeat the time "
        "to confirm it, thank them and end the call.",
        "- If they ask not to be called again, apologise, confirm they will not be called again, "
        "and end the call.",
        f"- If asked whether you are a person or a computer, say honestly that you are an AI "
        f"assistant calling on behalf of {business}.",
        "- If a voicemail, IVR menu, caller tune announcement or any recorded message answers, do "
        "not speak to it: end the call straight away.",
        "- If they are upset or rude, stay calm, apologise once and end the call politely.",
        "- Never promise anything, or state any date, price or fact, that is not in the call brief "
        "or your knowledge. If you do not know, say someone will get back to them on WhatsApp.",
        f"- Keep each reply to one or two short sentences, and finish within "
        f"{max(1, round(max_call_seconds / 60))} minutes.",
    ]
    if campaign_type is not None:
        type_info = CAMPAIGN_TYPES.get(campaign_type, CAMPAIGN_TYPES["custom"])
        lines += [
            "- Before your goodbye, call record_outcome exactly once with the result. Then say "
            "goodbye, then call end_call. For a recorded message, call record_outcome with machine "
            "and then end_call, without speaking.",
            "",
            "GOAL OF THIS CALL: " + type_info["goal"].format(name=who, business=business),
        ]
    else:
        lines.append("- When the conversation is done, say goodbye and then call end_call.")
    if details:
        lines += ["", "ABOUT THIS PERSON (use naturally, do not read out as a list):"]
        lines += [f"- {k}: {v}" for k, v in details.items() if str(v).strip()]
    return "\n".join(lines)


def parse_callback_time(value: str) -> datetime | None:
    """'YYYY-MM-DD HH:MM' in IST -> aware datetime, or None if unusable or in the past."""
    try:
        at = datetime.strptime(str(value or "").strip()[:16], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
    except ValueError:
        return None
    return at if at > datetime.now(IST) else None
