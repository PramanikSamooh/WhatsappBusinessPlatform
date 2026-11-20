"""Staff phone — people call clients from the dashboard over the VoiceLink number

    browser (mic + speaker) <-> /api/phone/ws <-> this module <-> VoiceLink media socket <-> client's phone

A staff call is placed exactly like an AI call (VoiceLink add_lead from the DID,
so the client sees our number), with mode=staff and the dashboard session id in
its custom parameters. When the client answers, VoiceLink opens its media
WebSocket on the same endpoint as AI calls; server.py sees mode=staff and
hands it here instead of to the AI.

Audio is G.711 A-law at 8 kHz both ways. The browser encodes and decodes it,
so this module only relays bytes (no transcoding, minimal delay). Both sides
are kept with their arrival times, mixed into one WAV when the call ends, and
saved like AI call recordings: every staff call is recorded (policy).

Calls are stored in the calls table (channel 'phone', direction 'outbound',
handled_by = the staff member's name) with any notes typed during the call.
"""

import asyncio
import base64
import datetime
import json
import time
from dataclasses import dataclass, field

import numpy as np
from fastapi import WebSocket, WebSocketDisconnect
from loguru import logger

import media_storage
import voicelink_client
from bot import save_recording
from call_campaign_db import is_do_not_call, normalize_indian_phone, parse_custom_parameters
from call_campaign_runner import classify_unanswered
from contacts_db import get_or_create_contact
from db import complete_call_record, create_call_record
from utils import generate_id

MODE = "staff"  # custom_parameters["mode"] that marks a staff call
RING_TIMEOUT_SECS = 75  # no answer and no word from VoiceLink by then -> give up


def _alaw_table() -> np.ndarray:
    """G.711 A-law byte -> 16-bit linear sample."""
    table = np.zeros(256, dtype=np.int16)
    for byte in range(256):
        a = byte ^ 0x55
        t = (a & 0x0F) << 4
        seg = (a & 0x70) >> 4
        if seg == 0:
            t += 8
        elif seg == 1:
            t += 0x108
        else:
            t = (t + 0x108) << (seg - 1)
        table[byte] = t if a & 0x80 else -t
    return table


_ALAW_TO_PCM = _alaw_table()


@dataclass
class StaffCall:
    session_id: str
    agent_ws: WebSocket
    phone: str
    name: str
    staff_name: str
    call_id: str = field(default_factory=generate_id)
    status: str = "dialing"   # dialing -> ringing -> connected -> ended
    voicelink_ws: WebSocket | None = None
    stream_sid: str | None = None
    voicelink_call_sid: str = ""
    connected_at: str = ""
    connected_mono: float = 0.0
    dialed_mono: float = field(default_factory=time.monotonic)
    notes: str = ""
    end_reason: str = ""
    # (seconds since connect, A-law bytes) for each side, for the recording
    heard: list = field(default_factory=list)   # the client
    spoken: list = field(default_factory=list)  # the staff member
    finalized: bool = False


# Live staff calls by session id (one per open dashboard phone).
_calls: dict[str, StaffCall] = {}
# Ring timers, kept so they aren't garbage-collected while waiting.
_timers: set[asyncio.Task] = set()


async def _send(call: StaffCall, message: dict):
    """Tell the dashboard about the call; it may have gone away, which is fine."""
    try:
        await call.agent_ws.send_text(json.dumps(message))
    except Exception:
        pass


async def handle_agent_socket(websocket: WebSocket):
    """One dashboard phone: dial, relay the staff member's audio, hang up, notes."""
    session_id = generate_id()
    call: StaffCall | None = None
    await websocket.send_text(json.dumps({
        "type": "ready",
        "enabled": voicelink_client.is_enabled() and bool(voicelink_client.DID_NUMBER),
        "did": voicelink_client.DID_NUMBER,  # the caller ID clients will see
    }))
    try:
        while True:
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                break
            audio = message.get("bytes")
            if audio is not None:
                if call and call.status == "connected" and call.voicelink_ws:
                    await _relay_to_client(call, audio)
                continue
            try:
                data = json.loads(message.get("text") or "{}")
            except ValueError:
                continue
            kind = data.get("type")
            if kind == "dial":
                if call and call.status != "ended":
                    await websocket.send_text(json.dumps({"type": "error", "message": "A call is already in progress"}))
                    continue
                call = await _dial(session_id, websocket, data)
            elif kind == "hangup" and call:
                await end_call(call, "hung up by staff")
            elif kind == "notes" and call:
                call.notes = str(data.get("text") or "")[:5000]
                if call.finalized:  # notes typed after the call ended still get saved
                    await complete_call_record(call.call_id, staff_notes=call.notes)
    except WebSocketDisconnect:
        pass
    finally:
        if call and call.status != "ended":
            await end_call(call, "dashboard closed")
        _calls.pop(session_id, None)


async def _dial(session_id: str, websocket: WebSocket, data: dict) -> StaffCall | None:
    phone = normalize_indian_phone(str(data.get("to") or ""))
    if not phone:
        await websocket.send_text(json.dumps({"type": "error", "message": "Enter a valid Indian phone number"}))
        return None
    if not voicelink_client.is_enabled() or not voicelink_client.DID_NUMBER:
        await websocket.send_text(json.dumps({"type": "error", "message": "VoiceLink calling is not configured"}))
        return None
    if await is_do_not_call(phone) and not data.get("force"):
        await websocket.send_text(json.dumps({"type": "confirm_do_not_call", "to": phone}))
        return None

    call = StaffCall(
        session_id=session_id,
        agent_ws=websocket,
        phone=phone,
        name=str(data.get("name") or "").strip()[:100],
        staff_name=str(data.get("staff") or "Staff").strip()[:60] or "Staff",
    )
    _calls[session_id] = call
    params = {"direction": "outbound", "mode": MODE, "staff_session": session_id, "name": call.name}
    try:
        await asyncio.to_thread(voicelink_client.place_call, phone, params)
    except Exception as e:
        logger.error(f"Staff call to {phone} failed to dial: {e}")
        call.status = "ended"
        await _send(call, {"type": "ended", "reason": f"VoiceLink error: {e}"})
        _calls.pop(session_id, None)
        return call
    logger.info(f"Staff call {call.call_id}: {call.staff_name} dialing {phone}")
    await _send(call, {"type": "status", "status": "dialing", "to": phone})
    timer = asyncio.create_task(_ring_timeout(call))
    _timers.add(timer)
    timer.add_done_callback(_timers.discard)
    return call


async def _ring_timeout(call: StaffCall):
    await asyncio.sleep(RING_TIMEOUT_SECS)
    if call.status in ("dialing", "ringing"):
        await end_call(call, "no answer")


async def _relay_to_client(call: StaffCall, audio: bytes):
    call.spoken.append((time.monotonic() - call.connected_mono, audio))
    message = {"event": "media", "media": {"payload": base64.b64encode(audio).decode("ascii")}}
    if call.stream_sid:
        message["stream_sid"] = call.stream_sid
        message["streamSid"] = call.stream_sid
    try:
        await call.voicelink_ws.send_text(json.dumps(message))
    except Exception:
        pass  # the socket is closing; end_call follows from the receive loop


def is_staff_call(custom_parameters) -> bool:
    return parse_custom_parameters(custom_parameters).get("mode") == MODE


async def handle_voicelink_leg(websocket: WebSocket, start) -> None:
    """The client answered: VoiceLink's media socket for a staff call (server.py routes it here)."""
    params = parse_custom_parameters(start.custom_parameters)
    call = _calls.get(str(params.get("staff_session") or ""))
    if not call or call.status == "ended":
        # The staff member hung up or closed the dashboard while it rang.
        logger.info(f"Staff call answered after the staff side left, hanging up ({start.to_number})")
        await websocket.close()
        return

    call.voicelink_ws = websocket
    call.stream_sid = start.stream_sid
    call.voicelink_call_sid = start.call_sid or ""
    call.connected_mono = time.monotonic()
    call.connected_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    call.status = "connected"
    logger.info(f"Staff call {call.call_id}: connected to {call.phone}")
    await _send(call, {"type": "status", "status": "connected"})
    try:
        await create_call_record(
            call.call_id, call.phone, call.name, call.connected_at,
            channel="phone", direction="outbound", voicelink_call_sid=call.voicelink_call_sid,
        )
        await complete_call_record(call.call_id, handled_by=call.staff_name)
        await get_or_create_contact(call.phone, call.name)
    except Exception as e:
        logger.error(f"Staff call {call.call_id}: failed to create call record: {e}")

    try:
        while call.status == "connected":
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                break
            raw = message.get("text")
            if raw is None and message.get("bytes") is not None:
                raw = message["bytes"].decode("utf-8", errors="replace")
            try:
                event = json.loads(raw or "{}")
            except ValueError:
                continue
            if event.get("event") == "media":
                audio = base64.b64decode((event.get("media") or {}).get("payload") or "")
                if audio:
                    call.heard.append((time.monotonic() - call.connected_mono, audio))
                    try:
                        await call.agent_ws.send_bytes(audio)
                    except Exception:
                        pass
            elif event.get("event") == "stop":
                break
    except WebSocketDisconnect:
        pass
    finally:
        await end_call(call, call.end_reason or "client hung up")


async def end_call(call: StaffCall, reason: str):
    """End and save a staff call however it ended (both sides, VoiceLink, timeouts)."""
    if call.status == "ended":
        return
    was_connected = call.status == "connected"
    call.status = "ended"
    call.end_reason = reason
    if call.voicelink_ws is not None:
        try:
            await call.voicelink_ws.close()  # closing the stream makes VoiceLink hang up
        except Exception:
            pass
    duration = time.monotonic() - call.connected_mono if was_connected else 0
    await _send(call, {"type": "ended", "reason": reason, "duration": round(duration)})
    logger.info(f"Staff call {call.call_id}: ended ({reason}) after {duration:.0f}s")
    if was_connected:
        await _finalize(call, duration)


async def _finalize(call: StaffCall, duration: float):
    if call.finalized:
        return
    call.finalized = True
    pcm = _mix_recording(call)
    await asyncio.to_thread(save_recording, call.call_id, pcm, 8000, 1)
    recording_path = (
        media_storage.build_recording_key(call.call_id) if media_storage.is_configured()
        else f"recordings/{call.call_id}.wav"
    )
    try:
        await complete_call_record(
            call.call_id,
            disconnected_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
            duration_seconds=duration,
            transcript="[]",
            recording_path=recording_path,
            handoff_requested=0,
            handoff_reason="",
            topics="[]",
            status="completed",
            hangup_reason=call.end_reason,
            staff_notes=call.notes,
        )
    except Exception as e:
        logger.error(f"Staff call {call.call_id}: failed to save the call: {e}")


def _mix_recording(call: StaffCall) -> bytes:
    """Both sides on one 8 kHz track, each chunk placed at the time it arrived."""
    chunks = call.heard + call.spoken
    if not chunks:
        return b""
    total = max(int(t * 8000) + len(a) for t, a in chunks)
    mix = np.zeros(total, dtype=np.int32)
    for t, audio in chunks:
        start = int(t * 8000)
        samples = _ALAW_TO_PCM[np.frombuffer(audio, dtype=np.uint8)]
        mix[start:start + len(samples)] += samples
    return np.clip(mix, -32768, 32767).astype(np.int16).tobytes()


async def on_webhook(event_name: str, call_info) -> None:
    """VoiceLink call events for staff calls: ringing, and calls that end unanswered."""
    params = parse_custom_parameters(call_info.custom_parameters)
    call = _calls.get(str(params.get("staff_session") or ""))
    if not call or call.status == "ended":
        return
    if event_name == "call.ringing" and call.status == "dialing":
        call.status = "ringing"
        await _send(call, {"type": "status", "status": "ringing"})
    elif event_name in ("call.ended", "call.completed", "call.failed") and call.status != "connected":
        status, cause = classify_unanswered(call_info)
        reason = {"busy": "busy", "no_answer": "no answer"}.get(status) or f"call failed ({cause or event_name})"
        await end_call(call, reason)
