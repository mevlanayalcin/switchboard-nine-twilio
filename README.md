# Switchboard Nine

Interactive **1989 blackout voice mystery** built on **Twilio ConversationRelay** where every phone keypress physically re-patches the caller across three suspect extensions, plays analog patch-bay sound effects, and switches the live ElevenLabs neural TTS voice mid-call without dropping the phone line.

Live hosted board and ConversationRelay endpoint:

- Companion Evidence Board & Operator Simulator: `https://switchboard-voice.94-237-97-125.sslip.io`
- TwiML Webhook: `POST https://switchboard-voice.94-237-97-125.sslip.io/twiml` (`X-Twilio-Signature` required)
- Twilio ConversationRelay WebSocket: `wss://switchboard-voice.94-237-97-125.sslip.io/ws/call` (`X-Twilio-Signature` required)
- Operator Simulator WebSocket: `wss://switchboard-voice.94-237-97-125.sslip.io/ws/sim` (origin-verified)

## Demo Video

- Public 1080p Live Demo (`2:17`): https://youtu.be/s1W65O-6dT0

## Why Switchboard Nine

Instead of forcing a single generic voice assistant over a phone line, Switchboard Nine treats **ConversationRelay** as a live multi-character theatrical switchboard:

- **Live Multi-Voice Switching**: Pressing **DTMF `1` / `2` / `3`** (or verbally asking for another person) cancels any ongoing utterance, plays `/static/audio/patch-click.wav` via `{"type": "play"}`, sends `{"type": "config", "language": {"ttsProvider": "ElevenLabs", "voice": ...}}`, and shifts both persona and TTS timbre mid-call.
- **Barge-In Interrogation Dynamics**: Interrupting a suspect triggers Twilio `interrupt`, rewrites history cleanly using `utteranceUntilInterrupt`, and raises that suspect's live stress meter by `+10`.
- **Caller-ID Persistence Across Callbacks**: Case state (battery clock, 8 canonical clues, 3 timeline contradictions, stress meters, and narrative memory) is keyed in SQLite WAL by normalized Caller ID — hanging up and dialing back resumes the exact blackout mystery.

## Architecture

![Switchboard Nine Architecture](docs/architecture.svg)

```
Caller PSTN / Operator Simulator
   │
   ▼ POST /twiml (<ConversationRelay>, ElevenLabs Mara Vance, Deepgram nova-3, Google Failover)
Twilio ConversationRelay  ◄═══ wss://.../ws/call ═══►  FastAPI Mystery Engine
   │  setup(from=CallerID) / prompt / interrupt / dtmf     │
   │  play(patch-click.wav) + config(voice 1|2|3)        ├──► Vertex AI Gemini SSE
   │                                                       │      └── Evidence Tool Loop:
   │                                                       │          reveal_clue · log_contradiction
   │                                                       │          adjust_suspect_stress · switch_extension
   │                                                       │          submit_final_verdict
   ▼ Companion Board (/ws/hud)                             └──► SQLite WAL keyed by Caller ID
```

## Cast & Extensions

| DTMF | Character | Role | ElevenLabs v4 Voice |
| --- | --- | --- | --- |
| `1` | Mara Vance | Chief Grid Dispatcher | `21m00Tcm4TlvDq8ikWAM-v4_turbo` |
| `2` | Hal Okafor | Substation 9 Field Engineer | `UgBBYS2sOqTuMpoF3BR0-v4_turbo` |
| `3` | June Park | Night-Watch Telemetry Archivist | `Fahco4VZzobUeiPqni1S-v4_turbo` |
| `*` | Evidence Board | Spoken clue & contradiction recap | Current line voice |
| `0` | Lockout Trigger | Plays `alarm-pulse.wav` and arms verdict | Current line voice |

## Quickstart

```bash
uv sync --dev
cp .env.example .env
uv run uvicorn app.main:app --host 127.0.0.1 --port 3121
```

Run tests:

```bash
uv run pytest -v
```

Open `http://127.0.0.1:3121`, enter any Caller ID, click **Pick Up Line**, interrogate suspects, test **Interrupt / Pressure**, switch lines via **DTMF 1 / 2 / 3**, and hang up / pick back up to watch SQLite callback persistence in action.

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `PUBLIC_BASE_URL` | Public HTTPS origin used for `wss://.../ws/call` and signature validation |
| `PORT` | HTTP listen port (`3121`) |
| `DB_PATH` | SQLite WAL file path |
| `VERTEX_ADC_PRIMARY` | Path to Google Authorized User ADC JSON for Vertex AI |
| `VERTEX_PROJECT_PRIMARY` | Primary GCP project ID for Vertex AI endpoint |
| `TWILIO_ACCOUNT_SID` | Enables outbound `/api/outbound-call` |
| `TWILIO_AUTH_TOKEN` | Enables `X-Twilio-Signature` enforcement on `/twiml`, `/connect-action`, and `/ws/call` |
| `TWILIO_PHONE_NUMBER` | E.164 Twilio sender number |
| `REQUIRE_TWILIO_SIGNATURE` | Defaults `true`; verifies Twilio webhooks & `/ws/call` upgrades |
| `ENABLE_OUTBOUND_CALLS` | Defaults `false`; set `true` with `OUTBOUND_OPERATOR_TOKEN` for gated US/CA demo calls |
| `OUTBOUND_OPERATOR_TOKEN` | Secret required in `X-Operator-Token` header when `/api/outbound-call` is enabled |

## License

MIT — see [LICENSE](LICENSE).
