# Switchboard Nine

Interactive **1989 blackout voice mystery** built on **Twilio ConversationRelay** where keys **1**, **2** and **3** switch between three witnesses. The engine sends the patch sound and the next voice configuration on the same connection.

## Call paths

| Interface | Purpose |
| --- | --- |
| `POST /twiml` | Signed voice webhook for the project number |
| `WSS /ws/call` | ConversationRelay connection using a signed upgrade and single-use setup token |
| `WSS /ws/sim` | Browser test client on the configured origin |
| `WSS /ws/hud` | Public dashboard with limited telemetry |

## Try the browser simulator

Use the local setup below. This exercise uses the app's simulator. It does not prove phone connectivity.

1. Select **Pick Up Line**. Ask Mara what seemed out of place when the lights went out.
2. Press **2** to patch in Hal. Interrupt his account and ask who can confirm it. Listen for the patch sound and voice change on a phone call.
3. Press **3** and ask June to check the order of events. Press `*` to hear the evidence recap.
4. Hang up and pick up again in the same tab. Check the line and evidence count before committing to a verdict with **0**.

The public board hides evidence. The simulator authenticates its private board after the WebSocket opens. Reloading the page loses the in-memory case token.

The phone route sets both `interruptible="any"` and `reportInputDuringAgentSpeech="any"` so speech and keypad presses can arrive during playback. The browser uses `/ws/sim` with optional local speech synthesis. It does not place a phone call. The video below illustrates that path.

## Simulator walkthrough

- Narrated browser simulation with synthetic audio (`2:17`): https://youtu.be/s1W65O-6dT0

## Why Switchboard Nine

Instead of forcing a single generic voice assistant over a phone line, Switchboard Nine treats **ConversationRelay** as a live multi-character theatrical switchboard:

- **Live Multi-Voice Switching**: Pressing **DTMF `1` / `2` / `3`** (or verbally asking for another person) cancels any ongoing utterance, plays `/static/audio/patch-click.wav` via `{"type": "play"}`, sends `{"type": "config", "language": {"ttsProvider": "ElevenLabs", "voice": ...}}`, and shifts both persona and TTS timbre mid-call.
- **Barge-In Interrogation Dynamics**: Interrupting a suspect triggers Twilio `interrupt`, rewrites history cleanly using `utteranceUntilInterrupt`, and raises that suspect's live stress meter by `+10`.
- **Caller-ID Persistence Across Callbacks**: A verified inbound number (A-level attestation) or a bound outbound destination can resume a saved case. Withheld or unattested numbers receive a separate case per call. Browser callbacks use a private token held in the open tab.

## Architecture

![Switchboard Nine Architecture](docs/architecture.svg)

```
Caller PSTN
   │
   ▼ POST /twiml (<ConversationRelay>, ElevenLabs Mara Vance, Deepgram nova-3, Google Failover)
Twilio ConversationRelay  ◄═══ wss://.../ws/call ═══►  FastAPI Mystery Engine
   │  setup(from=CallerID) / prompt / interrupt / dtmf     │
   │  play(patch-click.wav) + config(voice 1|2|3)        ├──► Vertex AI Gemini SSE
   │                                                       │      └── Evidence Tool Loop:
   │                                                       │          reveal_clue · log_contradiction
   │                                                       │          adjust_suspect_stress · switch_extension
   │                                                       │          submit_final_verdict
   ▼ Companion Board (/ws/hud)                             └──► SQLite WAL by verified or isolated identity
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

Use Python 3.12 or later, uv and Node.js 22 or later. The offline tests run browser helper code in Node.js. Set `REQUIRE_LIVE_VERTEX=1` only when explicitly running the separate cloud test.

```bash
uv sync --locked --dev
cp -n .env.example .env
# In .env, set VERTEX_ADC_PRIMARY and VERTEX_PROJECT_PRIMARY first.
# Local browser demo only. In .env use:
# PUBLIC_BASE_URL=http://127.0.0.1:3121
# REQUIRE_TWILIO_SIGNATURE=false
# ENABLE_OUTBOUND_CALLS=false
# ALLOW_LOCAL_SIM_ORIGINS=true
# Keep all Twilio credentials blank in this local-only mode.
uv run uvicorn app.main:app --host 127.0.0.1 --port 3121
```

Run tests:

```bash
uv run pytest -q --ignore=tests/test_live_vertex.py
```

Open `http://127.0.0.1:3121`, click **Pick Up Line**, interrogate suspects, test **Interrupt / Pressure**, switch lines via **DTMF 1 / 2 / 3**, and hang up / pick back up to watch SQLite callback persistence in action.

## Verify a phone deployment

The browser simulator runs only with signatures and outbound calling both disabled, on a private loopback server. Signed deployments disable the simulator and show a phone guide. Set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN and TWILIO_PHONE_NUMBER for signed calls. Both webhook and WebSocket setup must match the configured account and line. The database retains one SHA-256 digest per admitted CallSid to reject duplicate calls after temporary authentication data expires. This protection covers new admissions and records available at migration time.

For a judge calling in, use the project number supplied privately in the testing instructions. No operator token is needed to call in. The optional **Operator call** control is hidden when the outbound API is disabled or unconfigured. A carrier can still restrict outbound destinations.

1. Use a Twilio account with ConversationRelay enabled. Set the public HTTPS origin and the Twilio settings below. Set `REQUIRE_TWILIO_SIGNATURE=true` and `ALLOW_LOCAL_SIM_ORIGINS=false` before exposing the server. Never expose the unsigned loopback configuration. Keep the operator-only outbound dialer off unless explicitly needed.
2. Configure the voice number to send an HTTP **POST** to `https://voice.example.com/twiml` (replace the example host with your own domain). Serve `/ws/call` over WSS and preserve the public host through the proxy. Use one application worker for the in-memory connection limits.
3. Dial the assigned number. Confirm the greeting, a spoken exchange, an interruption and a keypad action. Check the corresponding completed call in Twilio. A green `/health`, a simulated WebSocket or a signed fixture alone cannot establish phone readiness.

To test the model separately, export the Vertex environment variables in the shell and run `REQUIRE_LIVE_VERTEX=1 uv run pytest -q tests/test_live_vertex.py`. This uses the configured cloud project. Never commit credentials or include operator tokens in public demo instructions.

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `PUBLIC_BASE_URL` | Public HTTPS origin used for `wss://.../ws/call` and signature validation |
| `PORT` | HTTP listen port (`3121`) |
| `DB_PATH` | SQLite WAL file path |
| `VERTEX_ADC_PRIMARY` | Path to Google authorized-user ADC JSON (refresh token) for Vertex AI |
| `VERTEX_PROJECT_PRIMARY` | Primary GCP project ID for Vertex AI endpoint |
| `TWILIO_ACCOUNT_SID` | Enables outbound `/api/outbound-call` |
| `TWILIO_AUTH_TOKEN` | Enables `X-Twilio-Signature` enforcement on `/twiml`, `/connect-action`, and `/ws/call` |
| `TWILIO_PHONE_NUMBER` | Required project phone number in E.164 format. Signed inbound calls must match this destination at admission and setup. |
| `REQUIRE_TWILIO_SIGNATURE` | Defaults `true`; verifies Twilio webhooks & `/ws/call` upgrades |
| `ENABLE_OUTBOUND_CALLS` | Defaults `false`; set `true` with `OUTBOUND_OPERATOR_TOKEN` for gated US/CA demo calls |
| `OUTBOUND_OPERATOR_TOKEN` | Secret required in `X-Operator-Token` header when `/api/outbound-call` is enabled |

## License

MIT — see [LICENSE](LICENSE).
