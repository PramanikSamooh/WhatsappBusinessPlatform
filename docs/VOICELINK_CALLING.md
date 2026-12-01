# AI phone calls on the VoiceLink number

The same AI agent that answers WhatsApp calls also answers, and can place, normal phone calls on
the Indian VoiceLink number. Phone calls show up in the dashboard's **Calls** panel next to
WhatsApp calls, marked with a **Phone** badge. They share the same contacts, block list,
transcript, recording, WhatsApp follow-up and n8n hook.

```
Caller ⇄ VoiceLink (PSTN) ⇄ wss://<host>/voicelink/ws/<token> ⇄ Pipecat ⇄ AI (Gemini Live or Sarvam)
                         └─ https://<host>/voicelink/webhook/<token>   (call events)
```

VoiceLink streams base64 G.711 A-law at 8 kHz as JSON over a WebSocket. The official
`voicelink[pipecat]` SDK provides `VoiceLinkFrameSerializer`, which converts it to PCM and back.
No SIP is involved. The agent's code is in `voicelink_bot.py`, and it reuses `bot.py`'s voice engine,
VAD and `end_call` setup.

`VOICE_ENGINE` picks the AI for both phone and WhatsApp calls:

| `VOICE_ENGINE` | Pipeline | Keys |
|---|---|---|
| `gemini` (default) | Gemini Live: listens, thinks and speaks in one model | `GOOGLE_API_KEY` |
| `sarvam` | Saaras v4 speech-to-text → `sarvam-105b-conversations` → Bulbul v4 Flash voice | `SARVAM_API_KEY` |

Sarvam settings: `SARVAM_TTS_SPEAKER` (default `simran_enhi_customer`), `SARVAM_TTS_LANGUAGE` (default `hi-IN`), `SARVAM_TTS_PACE`, and `SARVAM_KEYTERMS` (comma-separated words to recognise, such as course names). Switching back is just `VOICE_ENGINE=gemini` and a redeploy.

## Behaviour

| | |
|---|---|
| Inbound | Uses `knowledge/prompt_voice.md`, the same prompt as WhatsApp calls. Blocked contacts are dropped. |
| Outbound | `POST /api/voicelink/call` with `{to, name, purpose}`. VoiceLink dials the number, then the AI opens with the purpose (`knowledge/prompt_voice_outbound.md`). |
| Transfer | Only active when `VOICELINK_TRANSFER_NUMBER` is set. A caller who asks for a human is transferred through a VoiceLink `transfer` event. |
| Hang-up | The AI calls `end_call` after saying goodbye. The server then closes the stream. |
| Records | Rows go into the `calls` table with `channel='phone'`. The server also records a WAV file (and uploads to MinIO if configured), so the dashboard player works. VoiceLink's own recording URL and hangup reason are attached from webhooks. |
| Follow-up | Sends `VOICELINK_FOLLOWUP_TEMPLATE` if set. Otherwise sends the usual free-form follow-up, which only reaches callers who messaged us in the last 24 hours. |
| n8n | Same `call_ended` hook as WhatsApp calls, with extra `channel` and `direction` fields. |

### What the AI knows when a call starts

| Context | Which calls | Details |
|---|---|---|
| Call prompt | All | `prompt_voice.md` (incoming) or `prompt_voice_outbound.md` (outgoing). |
| Knowledge | All | Every `.md` file in `knowledge/` except `prompt_*`. A campaign can limit its calls to chosen files ("Knowledge the AI uses on these calls"; none ticked = all). |
| Campaign brief, type, language, CSV columns | Campaign calls | Set on the campaign and its recipient list. |
| Customer memory | All AI calls, phone and WhatsApp | `customer_memory.py`: the person's last 12 WhatsApp messages and last 3 finished calls from the past 90 days, including transcript endings, topics, campaign results (e.g. callback time) and staff notes. Capped at about 4,000 characters. The AI is told to use it naturally and never read it out or quote staff notes. Turn off with `CALL_CUSTOMER_MEMORY=false`; change the window with `CALL_MEMORY_DAYS`. |

## Outbound calling

You can place outbound calls in three ways:

- **One-off call from the dashboard:** use the **AI Call** button on a contact (Contacts tab) and type
  what the AI should call about.
- **One-off call from another system** (n8n, OneHub): `POST /api/voicelink/call` with
  `Authorization: Bearer <WA_API_KEY>` and the body `{"to": "98XXXXXXXX", "name": "...", "purpose": "..."}`.
- **Call campaigns:** open **Campaigns → AI Calls**. The AI calls a list of people, several at a
  time, for a birthday greeting, an admissions follow-up, a donation appeal or any other purpose.

### Call campaigns

1. **New Call Campaign.** Fill in these fields:
   - **Type**: *Birthday greeting*, *Lead / admissions*, *Donation appeal* or *Custom*. The type sets
     the AI's goal and the outcomes it can record, and fills in a starter purpose and brief to edit.
   - **Purpose**: what the AI opens with, e.g. "invite them to the alumni meet on 15 Nov".
   - **Brief**: details the AI can share and answer from, such as date, venue, fees, the cause, and
     FAQs. It applies to this campaign only, so the shared knowledge base doesn't need editing for
     each campaign. The AI never states a fact, price or date that isn't in the brief or knowledge.
   - **WhatsApp template** (optional), sent after a call where the person spoke, and **only when
     the call ended as**: tick outcomes (e.g. *Interested*) to send it only to those people.
   - **AI opens the call in** Hindi, English or Hinglish; it then follows whatever language the
     person uses.
   - **Calls at once** (up to the channels you own, `VOICELINK_MAX_CONCURRENT_CALLS`) and **max call
     length** (default 4 min; the AI is told to wrap up 30 s before, then the call ends).
   - **Call hours** (IST, default 10:00–19:00), **attempts per person** (default 2) and **retry gap**
     (default 60 min).
2. **Add people** with **Upload CSV** or **Add from CRM** (filter by stage or tags, e.g. tag
   `alumni`). The CSV needs a `phone` column and an optional `name` column. **Any other column**
   (`course`, `city`, `last_donation`, `dob`, ...) is given to the AI as details about that person.
   Duplicates, invalid numbers and numbers on the do-not-call list are left out.
3. **Start Calling.** Up to *Calls at once* people are dialled together. All campaigns share the
   channels, so two campaigns with 3 each on 4 channels run 4 calls in total.

On every outbound call the AI:

- confirms it is speaking to the right person, and asks when to call back if someone else answers;
- offers to call back if they're busy or driving, and repeats the agreed time;
- apologises and ends the call if they ask not to be called again (the number goes on the
  do-not-call list);
- says honestly that it's an AI assistant if asked;
- hangs up without speaking if a voicemail, IVR or recorded announcement answers;
- asks once if the person can hear it after 8 seconds of silence, then says goodbye;
- records an **outcome** before its goodbye.

| Outcome | Meaning | What happens next |
|---|---|---|
| Greeted | Birthday wish delivered | Done |
| Interested | Wants details, to join or to be contacted | Done; follow-up template if chosen |
| Pledged | Agreed to donate (amount and cause saved) | Done; follow-up template if chosen |
| Call back | Asked to be called at another time | Re-dialled at that time (next call window if outside hours), up to 2 extra attempts |
| Not interested / Already done | Declined, or already enrolled or donated | Done |
| Wrong number | Not the person, and they don't know them | Done, no follow-up |
| Do not call | Asked not to be called again | Added to the do-not-call list, no follow-up |
| Machine / IVR, No response | Nobody to talk to | Retried like a missed call |

Each person moves through these statuses:

| Status | Meaning |
|---|---|
| pending | Not called yet |
| dialing | VoiceLink is ringing them |
| in call | Talking to the AI |
| completed | Talked; see the outcome |
| call back | Waiting for the time they asked for |
| no answer / busy | Retried after the retry gap until the attempts run out |
| failed | VoiceLink refused the dial (shown with the reason) |
| skipped | On the do-not-call list, or not allowed in test mode |

The campaign shows how many were called and reached, talk minutes, and a count per outcome.
Answered calls also appear in the **Calls** tab with transcript and recording.

Other behaviour:

- **Pause** finishes the calls in progress, then stops. **Resume** carries on where it left off.
- A campaign that was running when the server restarted (for example on a redeploy) resumes by
  itself.
- If VoiceLink refuses 3 dials in a row (empty wallet, bad credentials, ...), the campaign pauses
  itself and shows the error at the top of the campaign.
- **Export Results** downloads a CSV with every person's status, outcome, callback time, interest,
  amount, notes and their CSV details.

### Do-not-call list and test mode

- **Do-not-call list** (button on the AI Calls page): numbers no campaign or AI Call button will
  dial. People who ask on a call not to be called again are added automatically; you can add or
  remove numbers by hand.
- **Test mode:** set `OUTBOUND_ALLOWED_TAG` (e.g. `test-approved`) and only CRM contacts with that
  tag can be called. Everyone else in a campaign is skipped, and the AI Call button refuses them. A
  banner on the AI Calls page shows when test mode is on. Tag the members who agreed to test in the
  Contacts tab.

### Background noise and nearby voices

`VOICE_NOISE_FILTER` cleans the caller's audio before the AI hears it, on every AI call:

| Setting | Removes | Cost |
|---|---|---|
| `none` (default) | nothing | - |
| `rnnoise` | steady noise: fans, traffic, hum, hiss. Other people's voices stay | free |
| `voicefocus` | noise **and nearby voices**: keeps only the main speaker (ai-coustics Quail Voice Focus, model `AIC_MODEL_ID`) | paid; `AIC_SDK_LICENSE` from developers.ai-coustics.io |

A missing or wrong key is logged and the call goes ahead without the filter. Staff phone calls
aren't affected (the browser already suppresses noise on the staff side).

### Misuse protection (all AI calls)

On every AI call (WhatsApp and phone, incoming and outgoing) the AI only helps with the business.
If a caller asks for something unrelated (a joke, a story, writing an email or essay, homework,
chatting to pass time), the AI reminds them once, politely, what it can help with. If they keep at
it, or are abusive or clearly wasting the line, it says one short polite closing line and hangs up.
The call is saved with the status **misuse**, no WhatsApp follow-up is sent, and the number goes on
the **Misuse list** (Calls tab). AI calls from numbers on that list are not answered until you
remove them. One off-topic remark from a genuine caller is not misuse.

### Staff phone (call clients yourself)

The **Phone** tab (bottom bar on mobile) lets staff call any number from the VoiceLink number,
talking through the browser's microphone and speaker. The client sees the VoiceLink number.

```
staff browser (mic/speaker) ⇄ /api/phone/ws ⇄ server ⇄ VoiceLink media socket ⇄ client's phone
```

- Enter your name once (it is saved on that device and stored with each call), type or paste
  the number, or press **Call** on a contact in the Contacts tab.
- **Every call is recorded** (both sides) and saved in the **Calls** tab with a *Staff* badge,
  your name and any notes typed during the call.
- Works in Chrome or Edge on desktop and Chrome on Android; allow the microphone on the first call.
  On mobile, use earphones to avoid echo.
- Numbers on the do-not-call list ask for confirmation before dialling.
- Staff calls use the same VoiceLink channels as AI calls. With all channels busy (for example a
  campaign running at full width) the call fails; pause the campaign or lower *Calls at once*.
- Keypad tones are not carried, so IVR menus on the other side can't be navigated.

How it works: the call is placed with VoiceLink's `add_lead` like an AI call, tagged
`mode=staff` in its custom parameters. When the client answers, VoiceLink opens the usual media
socket and `server.py` hands it to `staff_phone.py` instead of the AI. Audio stays G.711 A-law
at 8 kHz end to end (the browser encodes and decodes it), so the server only relays it.

Before a large campaign, check:

- **Wallet:** the *client* account's wallet pays for calls, at roughly ₹0.50 per minute.
- **Throughput:** about 25–30 calls an hour per channel.
- **Regulation:** for promotional calling in India, TRAI expects a registered 140-series number.
  Only call people who have a relationship with you and haven't opted out.

## Setup

1. Fill in the VoiceLink block in `.env` (see `.env.example`). Set `PUBLIC_BASE_URL`, then
   `VOICELINK_URL_TOKEN`, `VOICELINK_API_TOKEN` and `VOICELINK_DID`. Phone calling stays
   disabled while `VOICELINK_URL_TOKEN` is blank.
2. Redeploy. The reverse proxy must allow WebSocket upgrades on `/voicelink/ws/`.
3. In the running container, connect the number to the bot (one-time, idempotent). Run the
   first command to inspect the current setup, then the second to apply:
   ```bash
   python voicelink_provision.py --show
   python voicelink_provision.py
   ```
   The script prints the previous routing so you can restore it from the VoiceLink portal.
4. Call the number. For an outbound test (dials a real phone and uses wallet balance):
   ```bash
   curl -X POST https://<host>/api/voicelink/call \
     -H "Authorization: Bearer $WA_API_KEY" -H "Content-Type: application/json" \
     -d '{"to":"98XXXXXXXX","name":"Test","purpose":"a test call"}'
   ```

## Check on the first live calls

VoiceLink's docs and its SDK disagree in places. The code follows the SDK, which is based on
captured calls. Confirm these on the first live calls:

- **Hang-up**: VoiceLink documents no hang-up event from the bot side. Check that the call drops
  when the AI says goodbye.
- **Transfer**: the SDK marks the `{"event":"transfer","target":"..."}` event as unverified.
  Test it once with a 10-digit mobile.
- **Webhook shape**: all raw events are stored. Read them at `GET /api/voicelink/events` and
  check that the recording URL and hangup reason are attached to the call.

## Troubleshooting (from VoiceLink's SDK docs)

| Symptom | Fix |
|---|---|
| Call answers, then drops in under 1 s (cause 32) | Turn off the bot's "WebSocket API" toggle in the portal, or the wss host isn't reachable. |
| Outbound fails with "38 – Network out of order" | Number format. The code already sends the national number with `country_code=91`. |
| Answered but silent | The app is up but the AI isn't running. Check the logs, and `GOOGLE_API_KEY` or `SARVAM_API_KEY` (and its credit) for the engine in use. A Sarvam speaker name it rejects also shows in the logs. |
| Logs show alaw @ 8000 though the bot is set to l16_16k | Normal. VoiceLink ignores that setting and the serializer adapts. |
