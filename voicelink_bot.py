"""IFS AI Voice Bot — phone calls over VoiceLink

Same agent as bot.py (same voice engine — Gemini Live or Sarvam — knowledge,
prompts, VAD/turn-taking config and end_call tool), but for normal phone calls
on the VoiceLink Indian number instead of WhatsApp calls:

    caller <-> VoiceLink (PSTN) <-> wss://.../voicelink/ws/<token> <-> Pipecat <-> AI

VoiceLink streams base64 G.711 A-law @ 8 kHz as JSON frames. The official
VoiceLinkFrameSerializer (pip install "voicelink[pipecat]") converts that to
PCM and back, and turns barge-in interruptions into VoiceLink "clear" events.

Handles both directions:
- inbound:  someone dials the number -> prompt_voice.md (same as WhatsApp)
- outbound: POST /api/voicelink/call -> VoiceLink dials -> prompt_voice_outbound.md

Calls are stored in the same `calls` table (channel='phone'), so they show up
in the dashboard's Calls panel with transcript and recording.
"""

import asyncio
import datetime
import json
import os

from loguru import logger
from pipecat.adapters.schemas.function_schema import FunctionSchema
from pipecat.adapters.schemas.tools_schema import ToolsSchema
from pipecat.frames.frames import (
    EndFrame,
    LLMMessagesAppendFrame,
    LLMRunFrame,
    OutputTransportMessageUrgentFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.services.llm_service import FunctionCallParams
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from voicelink.integrations.pipecat import VoiceLinkFrameSerializer
from voicelink.media.events import StartEvent, build_transfer

import media_storage
from bot import (
    _DEFAULT_VOICE_PROMPT,
    _end_call_function,
    build_noise_filter,
    build_voice_services,
    save_recording,
)
from call_campaign_db import (
    add_do_not_call,
    get_call_campaign,
    get_call_recipient,
    update_call_recipient,
)
from call_scripts import (
    CAMPAIGN_TYPES,
    NO_FOLLOWUP_OUTCOMES,
    UNREACHED_OUTCOMES,
    call_rules,
    outcome_function,
    parse_callback_time,
)
from chat_db import add_message, get_or_create_conversation
from contacts_db import get_or_create_contact, is_blocked
from db import complete_call_record, create_call_record
from hooks import send_call_summary
from customer_memory import build_customer_memory
from knowledge import load_knowledge, load_prompt
from misuse import MISUSE_RULE, add_to_misuse_list, flag_misuse_function, is_on_misuse_list
from utils import detect_handoff, extract_topics, generate_id
from whatsapp_messaging import send_followup_message, send_whatsapp_template

_BUSINESS_NAME = os.getenv("BUSINESS_NAME", "Our Business")
_BUSINESS_SHORT = os.getenv("BUSINESS_SHORT", "")
_BUSINESS_CITY = os.getenv("BUSINESS_CITY", "")

_DID_NUMBER = os.getenv("VOICELINK_DID", "")
# Number the AI transfers to when a caller asks for a human. Blank = no
# transfer tool; the AI offers a callback instead (as on WhatsApp calls).
_TRANSFER_NUMBER = os.getenv("VOICELINK_TRANSFER_NUMBER", "")
# VoiceLink support confirmed transfers take the bare 10-digit number, so
# +91 / 91 / 0 prefixes in the setting are dropped.
_TRANSFER_DIGITS = "".join(c for c in _TRANSFER_NUMBER if c.isdigit())
_TRANSFER_TARGET = _TRANSFER_DIGITS[-10:] if len(_TRANSFER_DIGITS) > 10 else _TRANSFER_DIGITS
# Approved WhatsApp template sent after a phone call ({{1}} = caller name).
# Phone callers usually have no open 24h WhatsApp window, so free-form
# follow-ups (send_followup_message) only reach people who recently messaged us.
_FOLLOWUP_TEMPLATE = os.getenv("VOICELINK_FOLLOWUP_TEMPLATE", "")
_FOLLOWUP_TEMPLATE_LANG = os.getenv("VOICELINK_FOLLOWUP_TEMPLATE_LANG", "en")

# Both voice engines take 16 kHz in and speak 24 kHz out; the serializer
# resamples VoiceLink's 8 kHz A-law to and from these.
_PIPELINE_IN_RATE = 16000
_PIPELINE_OUT_RATE = 24000

# Outbound calls: seconds of silence after the AI speaks before it checks in,
# the length cap for one-off calls (campaigns set their own), and how long
# before the cap the AI is asked to wrap up.
_SILENCE_SECS = 8
_ONE_OFF_MAX_CALL_SECS = 300
_WRAP_UP_SECS = 30
# Marks instructions slipped to the AI mid-call; they are left out of transcripts.
_NOTE_PREFIX = "[Note to assistant]"
_UNREACHED_REASON = {"machine": "answering machine / recorded message", "no_response": "no one spoke"}

_DEFAULT_OUTBOUND_PROMPT = """You are an AI voice assistant for {business_name}{business_location}, making an outbound call
to {customer_name} about: {purpose}. Introduce yourself and the reason in one or two sentences, keep replies short,
match their language (Hindi or English), only use the knowledge below. When done, say goodbye and then call end_call.

YOUR KNOWLEDGE:
{knowledge}
"""

_TRANSFER_RULE = (
    "\n\nTRANSFERS (this replaces any callback rule above): If the caller asks for a human, "
    "say \"Sure, let me connect you to our team\" and then call the transfer_call function."
)

_transfer_call_function = FunctionSchema(
    name="transfer_call",
    description=(
        "Transfer the phone call to a human team member. Call this AFTER telling the caller "
        "you are connecting them. Use only when they explicitly ask for a human."
    ),
    properties={
        "reason": {"type": "string", "description": "Why the caller needs a human"},
    },
    required=["reason"],
)


# Live phone calls, so VoiceLink's call.ended webhook can close a session whose
# media stream VoiceLink left open (seen after a call transfer) — otherwise the
# call is never saved. Keyed by VoiceLink call id and by caller number, since the
# webhook's call id isn't guaranteed to match the start frame's.
_live_calls: dict[str, PipelineTask] = {}
_ENDED_GRACE_SECS = 5  # give the stream time to close on its own first


async def end_live_call(voicelink_call_id: str | None, phones: list[str]):
    """Called when VoiceLink reports a call ended: close our session if it's still open."""
    keys = [k for k in [voicelink_call_id, *(normalize_phone(p) for p in phones)] if k]
    task = next((_live_calls[k] for k in keys if k in _live_calls), None)
    if not task:
        return
    await asyncio.sleep(_ENDED_GRACE_SECS)
    if task.has_finished():
        return
    logger.info(f"VoiceLink reported call {voicelink_call_id} ended but its stream is still open; closing it")
    await task.cancel()


def normalize_phone(raw: str | None) -> str:
    """VoiceLink sends 10-digit, 0-prefixed, 91-prefixed or +91 numbers.

    Return 91XXXXXXXXXX — the same form WhatsApp wa_ids use — so a phone caller
    matches their existing WhatsApp contact.
    """
    digits = "".join(c for c in (raw or "") if c.isdigit())
    if len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) == 10:
        digits = "91" + digits
    return digits


def _is_outbound(start: StartEvent) -> bool:
    params = start.custom_parameters or {}
    direction = str(params.get("direction", "")).lower()
    if direction in ("outbound", "inbound"):
        return direction == "outbound"
    # VoiceLink injects outboundQueueId into custom parameters for add_lead calls.
    if "outboundQueueId" in params:
        return True
    return bool(_DID_NUMBER) and normalize_phone(start.from_number) == normalize_phone(_DID_NUMBER)


def _build_system_prompt(
    outbound: bool, knowledge: str, customer_name: str, purpose: str, brief: str = "",
    call_handling: str = "", memory: str = "",
) -> str:
    business_label = _BUSINESS_NAME
    if _BUSINESS_SHORT and _BUSINESS_SHORT != _BUSINESS_NAME:
        business_label = f"{_BUSINESS_NAME} ({_BUSINESS_SHORT})"
    values = dict(
        knowledge=knowledge or "No knowledge documents loaded yet.",
        business_name=business_label,
        business_short=_BUSINESS_SHORT or _BUSINESS_NAME,
        business_location=f", {_BUSINESS_CITY}" if _BUSINESS_CITY else "",
        customer_name=customer_name or "the customer",
        purpose=purpose or "a follow-up on their enquiry",
    )
    if outbound:
        prompt = load_prompt("voice_outbound", _DEFAULT_OUTBOUND_PROMPT).format(**values)
    else:
        prompt = load_prompt("voice", _DEFAULT_VOICE_PROMPT).format(**values)
    if brief:
        # Campaign-specific details (event info, FAQs) — kept out of the shared
        # knowledge base so each campaign can carry its own.
        prompt += f"\n\nCALL BRIEF (details for this call; use them to answer questions):\n{brief}"
    # What this person said in earlier chats and calls (customer_memory.py).
    prompt += memory
    return (
        prompt + (_TRANSFER_RULE if _TRANSFER_NUMBER else "") + call_handling
        + MISUSE_RULE.format(business=_BUSINESS_SHORT or _BUSINESS_NAME)
    )


def _json_dict(value) -> dict:
    try:
        parsed = json.loads(value or "{}")
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


async def _save_campaign_outcome(
    recipient_id: str, campaign: dict, outcome: str, details: dict,
    duration_seconds: float, handoff_requested: bool,
):
    """Store a campaign call's outcome and decide what happens to the person next."""
    now = datetime.datetime.now(datetime.timezone.utc)
    gap = campaign.get("retry_gap_minutes")
    retry_at = now + datetime.timedelta(minutes=int(60 if gap is None else gap))
    fields = dict(
        status="completed",
        duration_seconds=duration_seconds,
        handoff_requested=1 if handoff_requested else 0,
        outcome=outcome,
        outcome_details=json.dumps(details, ensure_ascii=False),
    )
    if outcome in UNREACHED_OUTCOMES:
        # Nobody to talk to: retry like a missed call.
        fields.update(status="no_answer", hangup_reason=_UNREACHED_REASON[outcome],
                      next_attempt_at=retry_at.isoformat())
    elif outcome == "callback":
        # At the time they asked for; outside call hours it goes at the next window.
        at = parse_callback_time(details.get("callback_at", ""))
        fields.update(status="callback",
                      next_attempt_at=(at.astimezone(datetime.timezone.utc) if at else retry_at).isoformat())
    await update_call_recipient(recipient_id, **fields)


async def _send_phone_followup(phone, name, handoff_requested, transcript, topics, knowledge, template=""):
    """WhatsApp follow-up after a phone call (template if configured, else free-form)."""
    template = template or _FOLLOWUP_TEMPLATE
    if not template:
        await send_followup_message(
            phone, name, handoff_requested,
            transcript=transcript, topics=topics, knowledge_context=knowledge,
        )
        return
    result = await send_whatsapp_template(
        to_phone=phone,
        template_name=template,
        language=_FOLLOWUP_TEMPLATE_LANG,
        components=[{"type": "body", "parameters": [{"type": "text", "text": name or "there"}]}],
    )
    if not result.get("success"):
        logger.error(f"Phone follow-up template to {phone} failed: {result.get('error')}")
        return
    # Record it so the inbox/AI has context if the caller replies on WhatsApp.
    contact = await get_or_create_contact(phone, name)
    conv = await get_or_create_conversation(phone, name, contact["id"])
    await add_message(
        conv["id"], "assistant", f"[Template: {template}] (after phone call)",
        wa_message_id=result.get("wa_message_id", ""), direction="outbound", source="voicelink",
    )


async def run_voicelink_bot(websocket, start: StartEvent, start_raw: str):
    """Run one AI phone call on an already-accepted VoiceLink WebSocket.

    server.py reads frames until VoiceLink's ``start`` event (caller number,
    custom parameters, media format) and passes it in, so the caller is known
    before the pipeline is built.
    """
    call_id = generate_id()
    outbound = _is_outbound(start)
    direction = "outbound" if outbound else "inbound"
    params = start.custom_parameters or {}
    caller_phone = normalize_phone(start.to_number if outbound else start.from_number)
    caller_name = str(params.get("name") or params.get("customer_name") or "")
    purpose = str(params.get("purpose") or "")
    # Set by call_campaign_runner for campaign calls; links this call to its recipient.
    recipient_id = str(params.get("recipient_id") or "")
    campaign_id = str(params.get("call_campaign_id") or "")
    campaign = await get_call_campaign(campaign_id) if campaign_id else None
    recipient = await get_call_recipient(recipient_id) if recipient_id else None
    if campaign:
        purpose = purpose or campaign["purpose"]
    # None for one-off outbound calls, which have no outcome to record.
    campaign_type = (campaign.get("campaign_type") or "custom") if campaign else None
    max_call_seconds = int((campaign or {}).get("max_call_seconds") or _ONE_OFF_MAX_CALL_SECS)
    logger.info(
        f"Call {call_id}: phone {direction} {caller_phone} ({caller_name or 'unknown'}) "
        f"voicelink_call_sid={start.call_sid} params={params}"
    )

    if not outbound and caller_phone and await is_blocked(caller_phone):
        logger.info(f"Call {call_id}: BLOCKED caller {caller_phone}, closing stream")
        await websocket.close()
        return
    if not outbound and caller_phone and await is_on_misuse_list(caller_phone):
        logger.info(f"Call {call_id}: {caller_phone} is on the misuse list, closing stream")
        await websocket.close()
        return

    # A campaign can limit its calls to chosen knowledge documents ('' = all).
    knowledge_context = load_knowledge((campaign or {}).get("knowledge_files"))
    memory = await build_customer_memory(caller_phone) if caller_phone else ""

    # Feed the start frame we already consumed to the serializer so it learns
    # stream_sid and the media format exactly as if it had read it itself.
    serializer = VoiceLinkFrameSerializer()
    await serializer.deserialize(start_raw)

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            # 20 ms packets (160 bytes of A-law), the telephony norm and what the
            # WhatsApp bot uses (Pipecat's default is 40 ms).
            audio_out_10ms_chunks=2,
            add_wav_header=False,
            serializer=serializer,
            audio_in_filter=build_noise_filter(),  # VOICE_NOISE_FILTER (none by default)
        ),
    )

    call_handling = ""
    if outbound:
        call_handling = call_rules(
            caller_name,
            _BUSINESS_SHORT or _BUSINESS_NAME,
            (campaign or {}).get("language") or "hindi",
            max_call_seconds,
            campaign_type,
            _json_dict((recipient or {}).get("variables")),
        )
    # Same engine and voice as WhatsApp calls (VOICE_ENGINE: gemini or sarvam).
    listen, respond, llm, user_params = build_voice_services(
        _build_system_prompt(
            outbound, knowledge_context, caller_name, purpose, (campaign or {}).get("brief", ""),
            call_handling, memory,
        )
    )
    if outbound:
        # Fires when the person stays silent this long after the AI stops speaking.
        user_params.user_idle_timeout = _SILENCE_SECS

    if outbound:
        who = caller_name or "the customer"
        kickoff = (
            f"The call to {who} has just been answered. Greet them, confirm you are speaking "
            f"with {who}, and say why you are calling."
        )
    else:
        kickoff = f"A customer is calling {_BUSINESS_SHORT or _BUSINESS_NAME}. Greet them briefly."
    tools = [_end_call_function, flag_misuse_function] + ([_transfer_call_function] if _TRANSFER_NUMBER else [])
    if campaign_type is not None:
        tools.append(outcome_function(campaign_type))
    context = LLMContext(
        [{"role": "user", "content": kickoff}], tools=ToolsSchema(standard_tools=tools)
    )
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context, user_params=user_params
    )
    audiobuffer = AudioBufferProcessor(num_channels=1)

    pipeline = Pipeline(
        [
            transport.input(),
            *listen,
            user_aggregator,
            *respond,
            transport.output(),
            audiobuffer,
            assistant_aggregator,
        ]
    )
    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=_PIPELINE_IN_RATE,
            audio_out_sample_rate=_PIPELINE_OUT_RATE,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    recording_rel_path = f"recordings/{call_id}.wav"
    state = {
        "connected_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "transferred_to": "",
        "finalized": False,
        "outcome": "",          # set by the record_outcome tool
        "outcome_details": {},
        "silences": 0,          # idle timeouts since the person last spoke
        "misuse": "",           # reason, if the AI ended the call for misuse
    }

    try:
        await create_call_record(
            call_id, caller_phone, caller_name, state["connected_at"],
            channel="phone", direction=direction, voicelink_call_sid=start.call_sid or "",
        )
    except Exception as e:
        logger.error(f"Call {call_id}: Failed to create DB record: {e}")
    if recipient_id:
        try:
            await update_call_recipient(recipient_id, status="in_call", call_id=call_id)
        except Exception as e:
            logger.error(f"Call {call_id}: Failed to mark campaign recipient in_call: {e}")
    if caller_phone:
        try:
            await get_or_create_contact(caller_phone, caller_name)
        except Exception as e:
            logger.error(f"Call {call_id}: Failed to create contact: {e}")

    async def finalize_call():
        if state["finalized"]:
            return
        state["finalized"] = True
        disconnected_at = datetime.datetime.now(datetime.timezone.utc).isoformat()

        try:
            await audiobuffer.stop_recording()
        except Exception as e:
            logger.error(f"Call {call_id}: stop_recording failed: {e}")

        transcript = []
        for msg in context.messages:
            role, content = msg.get("role", ""), msg.get("content", "")
            if (role in ("user", "assistant") and content and content != kickoff
                    and not str(content).startswith(_NOTE_PREFIX)):
                transcript.append({"role": role, "content": str(content)})
        spoke = any(t["role"] == "user" for t in transcript)
        handoff_requested, handoff_reason = detect_handoff(transcript)
        if state["transferred_to"]:
            handoff_requested, handoff_reason = True, f"Transferred to {state['transferred_to']}"
        topics = extract_topics(transcript)
        duration_seconds = (
            datetime.datetime.fromisoformat(disconnected_at)
            - datetime.datetime.fromisoformat(state["connected_at"])
        ).total_seconds()
        logger.info(
            f"Call {call_id}: phone call ended after {duration_seconds:.0f}s, "
            f"{len(transcript)} turns, topics={topics}, handoff={handoff_requested}"
        )

        if media_storage.is_configured():
            recording_store_path = media_storage.build_recording_key(call_id)
        else:
            recording_store_path = recording_rel_path
        try:
            await complete_call_record(
                call_id,
                disconnected_at=disconnected_at,
                duration_seconds=duration_seconds,
                transcript=json.dumps(transcript, ensure_ascii=False),
                recording_path=recording_store_path,
                handoff_requested=1 if handoff_requested else 0,
                handoff_reason=handoff_reason,
                topics=json.dumps(topics, ensure_ascii=False),
                transferred_to=state["transferred_to"],
                # A completed transfer already reached a human; only flag callbacks.
                status=(
                    "misuse" if state["misuse"]
                    else "handoff_pending" if handoff_requested and not state["transferred_to"] else "completed"
                ),
            )
        except Exception as e:
            logger.error(f"Call {call_id}: CRITICAL — failed to update DB record: {e}", exc_info=True)
        if state["misuse"] and caller_phone:
            try:
                await add_to_misuse_list(caller_phone, state["misuse"], f"phone call ({direction})", call_id)
            except Exception as e:
                logger.error(f"Call {call_id}: Failed to add to misuse list: {e}")

        outcome = ""
        if recipient_id:
            # The AI's own record of the call, or a best guess if it never made one.
            outcome = state["outcome"] or (
                ("callback" if handoff_requested else "other") if spoke else "no_response"
            )
            if state["misuse"] and not state["outcome_details"].get("notes"):
                state["outcome_details"]["notes"] = f"ended for misuse: {state['misuse']}"
            try:
                await _save_campaign_outcome(
                    recipient_id, campaign or {}, outcome, state["outcome_details"],
                    duration_seconds, handoff_requested,
                )
                if outcome == "do_not_call" and caller_phone:
                    await add_do_not_call(
                        caller_phone,
                        reason=state["outcome_details"].get("notes") or "asked on a call",
                        source=f"call campaign: {(campaign or {}).get('name', '')}",
                    )
            except Exception as e:
                logger.error(f"Call {call_id}: Failed to update campaign recipient: {e}")
            logger.info(f"Call {call_id}: campaign outcome {outcome} {state['outcome_details']}")

        followup_on = [o.strip() for o in ((campaign or {}).get("followup_on") or "").split(",") if o.strip()]
        wants_followup = (
            spoke  # nobody spoke = no answer / instant hang-up
            and not state["misuse"]
            and outcome not in NO_FOLLOWUP_OUTCOMES
            and (not outcome or not followup_on or outcome in followup_on)
        )
        if caller_phone and wants_followup:
            try:
                await _send_phone_followup(
                    caller_phone, caller_name, handoff_requested, transcript, topics, knowledge_context,
                    template=(campaign or {}).get("followup_template", ""),
                )
            except Exception as e:
                logger.error(f"Call {call_id}: Failed to send WhatsApp follow-up: {e}")

        try:
            await send_call_summary({
                "call_id": call_id,
                "channel": "phone",
                "direction": direction,
                "caller_phone": caller_phone,
                "caller_name": caller_name,
                "connected_at": state["connected_at"],
                "disconnected_at": disconnected_at,
                "duration_seconds": duration_seconds,
                "transcript": transcript,
                "handoff_requested": handoff_requested,
                "handoff_reason": handoff_reason,
                "topics": topics,
                "recording_path": recording_rel_path,
            })
        except Exception as e:
            logger.error(f"Call {call_id}: Failed to send to n8n: {e}")

    async def handle_end_call(fn: FunctionCallParams):
        reason = fn.arguments.get("reason", "conversation complete")
        if state["transferred_to"]:
            # Closing the stream mid-transfer makes VoiceLink drop the whole call,
            # including the leg to the human. VoiceLink ends the stream itself.
            logger.info(f"Call {call_id}: ignoring end_call during transfer — {reason}")
            await fn.result_callback(
                {"status": "ignored", "instruction": "The call is being transferred. Stay silent."}
            )
            return
        logger.info(f"Call {call_id}: LLM triggered end_call — {reason}")
        await fn.result_callback({"status": "ending_call", "reason": reason})
        # Let the goodbye finish playing, then close the stream so VoiceLink hangs up.
        await asyncio.sleep(3)
        await task.queue_frame(EndFrame())

    async def handle_record_outcome(fn: FunctionCallParams):
        args = fn.arguments or {}
        allowed = CAMPAIGN_TYPES.get(campaign_type, CAMPAIGN_TYPES["custom"])["outcomes"]
        outcome = str(args.get("outcome") or "")
        if outcome not in allowed:
            await fn.result_callback(
                {"status": "error", "instruction": f"outcome must be one of: {', '.join(allowed)}"}
            )
            return
        state["outcome"] = outcome
        state["outcome_details"] = {
            k: args[k] for k in ("callback_at", "interest", "amount", "notes") if args.get(k) not in (None, "")
        }
        logger.info(f"Call {call_id}: outcome recorded — {outcome} {state['outcome_details']}")
        if outcome == "machine":
            instruction = "Recorded. Call end_call now, without speaking."
        else:
            instruction = "Recorded. Now say a short goodbye and then call end_call."
        await fn.result_callback({"status": "recorded", "instruction": instruction})

    async def handle_transfer_call(fn: FunctionCallParams):
        reason = fn.arguments.get("reason", "")
        if state["transferred_to"]:
            await fn.result_callback({"status": "already_transferring"})
            return
        # Set before the pause so an end_call arriving meanwhile is ignored.
        state["transferred_to"] = _TRANSFER_TARGET
        logger.info(f"Call {call_id}: transferring to {_TRANSFER_TARGET} — {reason}")
        await fn.result_callback({
            "status": "transferring",
            "instruction": "The call is being connected to a team member now. "
                           "Say nothing more and do not call end_call.",
        })
        await asyncio.sleep(2)  # let "connecting you now" finish playing
        message = build_transfer(_TRANSFER_TARGET)
        logger.info(f"Call {call_id}: sending VoiceLink transfer {message}")
        await task.queue_frame(OutputTransportMessageUrgentFrame(message=message))

    async def handle_flag_misuse(fn: FunctionCallParams):
        state["misuse"] = str((fn.arguments or {}).get("reason") or "misuse")[:300]
        logger.info(f"Call {call_id}: misuse flagged — {state['misuse']}")
        await fn.result_callback({"status": "recorded", "instruction": "Now call end_call."})

    llm.register_function("end_call", handle_end_call)
    llm.register_function("flag_misuse", handle_flag_misuse)
    if _TRANSFER_NUMBER:
        llm.register_function("transfer_call", handle_transfer_call)
    if campaign_type is not None:
        llm.register_function("record_outcome", handle_record_outcome)

    async def note_to_ai(text: str):
        """Tell the AI something mid-call (kept out of the saved transcript)."""
        await task.queue_frame(
            LLMMessagesAppendFrame(messages=[{"role": "user", "content": f"{_NOTE_PREFIX} {text}"}], run_llm=True)
        )

    @user_aggregator.event_handler("on_user_turn_started")
    async def on_user_turn_started(aggregator, strategy):
        state["silences"] = 0

    @user_aggregator.event_handler("on_user_turn_idle")
    async def on_user_idle(aggregator):
        """Silence on the line after the AI spoke: check once, then say goodbye, then hang up."""
        if state["finalized"] or state["transferred_to"]:
            return
        state["silences"] += 1
        logger.info(f"Call {call_id}: no reply for {_SILENCE_SECS}s (#{state['silences']})")
        if state["silences"] == 1:
            await note_to_ai("The person has not said anything. Ask once, briefly, whether they can hear you.")
        elif state["silences"] == 2:
            await note_to_ai("There is still no reply. Say a short goodbye and call end_call.")
        else:
            await task.queue_frame(EndFrame())

    async def enforce_time_limit():
        """Ask the AI to wrap up near the limit, then hang up if it hasn't."""
        await asyncio.sleep(max(30, max_call_seconds - _WRAP_UP_SECS))
        if state["finalized"] or state["transferred_to"]:
            return
        logger.info(f"Call {call_id}: {max_call_seconds}s limit near, asking the AI to wrap up")
        await note_to_ai(
            "Time is almost up. Record the outcome if you have not yet, then say a short "
            "goodbye and call end_call."
        )
        await asyncio.sleep(_WRAP_UP_SECS + 15)
        if not state["finalized"] and not state["transferred_to"]:
            logger.info(f"Call {call_id}: time limit reached, hanging up")
            await task.queue_frame(EndFrame())

    time_limit_task = None

    @audiobuffer.event_handler("on_audio_data")
    async def on_audio_data(buffer, audio, sample_rate, num_channels):
        save_recording(call_id, audio, sample_rate, num_channels)

    @transport.event_handler("on_client_connected")
    async def on_connected(transport_obj, client):
        nonlocal time_limit_task
        await audiobuffer.start_recording()
        await task.queue_frames([LLMRunFrame()])
        if outbound:
            time_limit_task = asyncio.create_task(enforce_time_limit())

    @transport.event_handler("on_client_disconnected")
    async def on_disconnected(transport_obj, client):
        logger.info(f"Call {call_id}: VoiceLink disconnected")
        await task.cancel()

    live_keys = [k for k in (start.call_sid, caller_phone) if k]
    for key in live_keys:
        _live_calls[key] = task
    try:
        await PipelineRunner(handle_sigint=False).run(task)
    finally:
        if time_limit_task:
            time_limit_task.cancel()
        for key in live_keys:
            if _live_calls.get(key) is task:
                del _live_calls[key]
        # Runs whether the caller hung up (VoiceLink "stop"), the AI hung up, the
        # socket dropped, or VoiceLink reported the call ended (end_live_call) —
        # so every phone call is saved exactly once.
        await finalize_call()
