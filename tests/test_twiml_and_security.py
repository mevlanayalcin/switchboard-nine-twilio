"""Tests for Switchboard Nine TwiML, audio assets, signature security, and outbound validation."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient
from twilio.request_validator import RequestValidator

from app.config import Settings
from app.main import create_app


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults: dict = {
        "public_base_url": "https://switchboard.test",
        "db_path": str(tmp_path / "switchboard.db"),
        "vertex_adc_primary": str(tmp_path / "missing_adc.json"),
        "vertex_adc_fallback": "",
        "twilio_account_sid": "",
        "twilio_auth_token": "",
        "twilio_phone_number": "",
        "require_twilio_signature": False,
        "enable_outbound_calls": False,
        "outbound_operator_token": "",
        "allow_local_sim_origins": False,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def test_health_twiml_and_wav_assets(tmp_path: Path) -> None:
    app = create_app(_make_settings(tmp_path))
    with TestClient(app) as client:
        h = client.get("/health")
        assert h.status_code == 200
        assert h.json()["ws_url"] == "wss://switchboard.test/ws/call"

        tw = client.post("/twiml", data={"CallSid": "SB1", "From": "+15551231989"})
        assert tw.status_code == 200
        root = ET.fromstring(tw.text)
        cr = root.find("./Connect/ConversationRelay")
        assert cr is not None
        assert cr.attrib["voice"] == "21m00Tcm4TlvDq8ikWAM-v4_turbo"
        assert cr.attrib["dtmfDetection"] == "true"
        assert cr.attrib["reportInputDuringAgentSpeech"] == "any"

        for wav_name in ("patch-click.wav", "line-ring.wav", "alarm-pulse.wav"):
            wav = client.get(f"/static/audio/{wav_name}")
            assert wav.status_code == 200
            assert wav.content[:4] == b"RIFF"


def test_signature_ws_origin_and_outbound_guard(tmp_path: Path, caplog) -> None:
    token = "sb_secret_token_987654321"
    op_token = "sb_operator_token_1234567890"

    disabled_app = create_app(_make_settings(tmp_path / "disabled"))
    with TestClient(disabled_app) as c_dis:
        assert c_dis.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}).status_code == 403

    cfg = _make_settings(
        tmp_path,
        twilio_account_sid="AC" + "1" * 32,
        twilio_auth_token=token,
        twilio_phone_number="+14158900000",
        require_twilio_signature=True,
        enable_outbound_calls=True,
        outbound_operator_token=op_token,
        max_daily_outbound_calls=1,
        outbound_dest_cooldown_sec=120,
    )
    app = create_app(cfg)
    params = {"AccountSid": cfg.twilio_account_sid, "CallSid": "CA" + "2"*32, "From": "+14158909999", "Direction": "inbound", "To": "+14158900000"}
    validator = RequestValidator(token)
    sig = validator.compute_signature(
        "https://switchboard.test/twiml", params
    )
    spoof_sig = validator.compute_signature("https://evil.example/twiml", params)
    local_sig = validator.compute_signature("http://testserver/twiml", params)
    ws_sig = validator.compute_signature(
        "wss://switchboard.test/ws/call", {}
    )
    headers = {"X-Operator-Token": op_token}

    with TestClient(app) as client:
        assert client.post("/twiml", data=params).status_code == 403
        assert (
            client.post(
                "/twiml",
                data=params,
                headers={"X-Twilio-Signature": spoof_sig, "X-Forwarded-Host": "evil.example"},
            ).status_code
            == 403
        )
        assert client.post("/twiml", data=params, headers={"X-Twilio-Signature": local_sig}).status_code == 403
        assert client.post("/twiml", data=params, headers={"X-Twilio-Signature": sig}).status_code == 200

        # /connect-action rejects unsigned requests and returns literal hangup-only TwiML when signed
        ca_params = {"CallSid": "CA" + "2"*32, "HandoffData": '{"reasonCode":"supervisor-escalation","incidentId":"INC-1041"}'}
        ca_sig = validator.compute_signature("https://switchboard.test/connect-action", ca_params)
        assert client.post("/connect-action", data=ca_params).status_code == 403
        ca_ok = client.post("/connect-action", data=ca_params, headers={"X-Twilio-Signature": ca_sig})
        assert ca_ok.status_code == 200
        assert "<Hangup" in ca_ok.text and "<Say" not in ca_ok.text and "<Dial" not in ca_ok.text

        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws/call"):
                pass

        with client.websocket_connect("/ws/call", headers={"X-Twilio-Signature": ws_sig}) as ws:
            ws.send_json({"type": "setup", "callSid": "SB-WS-OK", "from": "+14158901989"})

        for bad_hdrs in (
            {},
            {"Origin": "https://evil.example"},
            {"Origin": "http://127.0.0.1:3121"},
            {"Origin": "http://switchboard.test"},
        ):
            with pytest.raises(WebSocketDisconnect):
                with client.websocket_connect("/ws/sim", headers=bad_hdrs):
                    pass

        assert client.get("/health").json()["simulator_available"] is False
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws/sim", headers={"Origin": "https://switchboard.test"}):
                pytest.fail("Public Origin must not authorize a model session")
        with TestClient(create_app(_make_settings(tmp_path / "local"), llm_override=object())) as local, local.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard.test"}
        ) as ws_sim:
            ws_sim.send_json({"type": "setup", "callSid": "SB-SIM-OK", "from": "SIM-TEST"})
            ready = ws_sim.receive_json()
            assert ready["type"] == "session_ready"
            ws_sim.send_text("é" * 5000)
            with pytest.raises(WebSocketDisconnect):
                ws_sim.receive_text()

        assert client.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}).status_code == 403
        assert client.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}, headers=[(b"x-operator-token", b"t\xe9st")]).status_code == 403
        assert client.post("/api/outbound-call", json={"to": "+14158901989", "consent": False}, headers=headers).status_code == 400
        for bad_num in (
            "123",
            "+447700900123",
            "+18765550101",
            "+14159760101",
            "+14159110101",
            "+15232345678",
            "+18\u0667\u06662345678",
        ):
            assert client.post("/api/outbound-call", json={"to": bad_num, "consent": True}, headers=headers).status_code == 422

        # Unauthenticated GET /api/case/{id} fails closed 403; authenticated GET returns 404 without creating a DB row
        assert client.get("/api/case/NONEXISTENT-CASE").status_code == 403
        assert client.get("/api/case/NONEXISTENT-CASE", headers=headers).status_code == 404
        assert app.state.db.get_session("NONEXISTENT-CASE") is None

        # Non-integer Twilio error code logs code=unknown without phone/body leak
        with caplog.at_level("WARNING"):
            app.state.http.post = AsyncMock(
                return_value=httpx.Response(400, json={"code": {"phone": "+14158901234"}})
            )
            assert client.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}, headers=headers).status_code == 502
        assert "+14158901234" not in caplog.text
        assert "code=unknown" in caplog.text

        # Short/malformed SID (<32 hex chars) returns 502 and retains slot against retries
        app.state.http.post = AsyncMock(return_value=httpx.Response(201, json={"sid": "CA12345678"}))
        assert client.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}, headers=headers).status_code == 502
        assert app.state.db.count_outbound_today() == 1
        # Next call hits daily cap (max=1) because the ambiguous slot was retained
        assert client.post("/api/outbound-call", json={"to": "+14158901990", "consent": True}, headers=headers).status_code == 429

    # Timeout retention test
    cfg2 = _make_settings(
        tmp_path / "t",
        twilio_account_sid="AC" + "1" * 32,
        twilio_auth_token=token,
        twilio_phone_number="+14158900000",
        enable_outbound_calls=True,
        outbound_operator_token=op_token,
        max_daily_outbound_calls=1,
    )
    app2 = create_app(cfg2)
    with TestClient(app2) as c2:
        app2.state.http.post = AsyncMock(side_effect=httpx.TimeoutException("timeout"))
        assert c2.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}, headers=headers).status_code == 504
        assert app2.state.db.count_outbound_today() == 1

    # Valid CA SID returns 201
    cfg3 = _make_settings(
        tmp_path / "ok",
        twilio_account_sid="AC" + "1" * 32,
        twilio_auth_token=token,
        twilio_phone_number="+14158900000",
        enable_outbound_calls=True,
        outbound_operator_token=op_token,
        max_daily_outbound_calls=1,
    )
    app3 = create_app(cfg3)
    with TestClient(app3) as c3:
        app3.state.http.post = AsyncMock(return_value=httpx.Response(201, json={"sid": "CA" + "a" * 32}))
        assert c3.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}, headers=headers).status_code == 201
        assert c3.post("/api/outbound-call", json={"to": "+14158901990", "consent": True}, headers=headers).status_code == 429

    unconfigured_app = create_app(
        _make_settings(tmp_path / "u", enable_outbound_calls=True, outbound_operator_token=op_token)
    )
    with TestClient(unconfigured_app) as client:
        assert client.post("/api/outbound-call", json={"to": "+14158901989", "consent": True}, headers=headers).status_code == 503


def test_constant_time_equal_surrogates_and_concurrent_outbound_limits(tmp_path: Path) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from app.db import MysteryDB
    from app.main import _redacted_catalogs
    from app.security import constant_time_equal, mask_phone

    assert constant_time_equal("\ud800", "secret") is False
    assert constant_time_equal("secret", "\ud800") is False
    assert constant_time_equal("t\xe9st", "t\xe9st") is True
    assert mask_phone({"k": 1}) == "***" and mask_phone(123456) == "***"
    clues_c, contras_c = _redacted_catalogs({"clues": None, "contradictions": [123, {"contradiction_id": ["bad"]}]})
    assert clues_c["C1"]["title"] == "Locked Clue C1" and contras_c["X1"]["title"] == "Locked Contradiction X1"

    db_file_cap = str(tmp_path / "sb_race_cap.db")
    db_cap_a, db_cap_b = MysteryDB(db_file_cap), MysteryDB(db_file_cap)

    def _attempt_cap(args: tuple[MysteryDB, str]):
        db_conn, phone = args
        return db_conn.reserve_outbound_slot(phone, max_daily=1, cooldown_sec=0)

    with ThreadPoolExecutor(max_workers=4) as pool:
        cap_results = list(
            pool.map(
                _attempt_cap,
                [(db_cap_a, "+14158900301"), (db_cap_b, "+14158900302"), (db_cap_a, "+14158900303"), (db_cap_b, "+14158900304")],
            )
        )
    assert sum(1 for ok, _ in cap_results if ok) == 1
    assert sorted(reason for ok, reason in cap_results if not ok) == ["daily_cap", "daily_cap", "daily_cap"]

    db_file_cd = str(tmp_path / "sb_race_cd.db")
    db_cd_a, db_cd_b = MysteryDB(db_file_cd), MysteryDB(db_file_cd)

    def _attempt_cd(db_conn: MysteryDB):
        return db_conn.reserve_outbound_slot("+14158900399", max_daily=10, cooldown_sec=300)

    with ThreadPoolExecutor(max_workers=4) as pool:
        cd_results = list(pool.map(_attempt_cd, [db_cd_a, db_cd_b, db_cd_a, db_cd_b]))
    assert sum(1 for ok, _ in cd_results if ok) == 1
    assert sorted(reason for ok, reason in cd_results if not ok) == ["cooldown", "cooldown", "cooldown"]

    # Wire panel credential redaction + authenticated /ws/sim reconnect flow
    import json, shutil, subprocess

    html_src = (Path(__file__).resolve().parent.parent / "static" / "index.html").read_text(encoding="utf-8")
    assert "redactWirePayload(" in html_src
    assert 'JSON.stringify(redactWirePayload(payload))' in html_src
    node_bin = shutil.which("node")
    assert node_bin is not None
    start_idx = html_src.index("function redactWirePayload(val) {")
    end_idx = html_src.index("function logWire(dir, payload) {")
    js_fn = html_src[start_idx:end_idx]
    node_out = subprocess.check_output(
        [
            node_bin,
            "-e",
            js_fn
            + '\nconsole.log(JSON.stringify(redactWirePayload({type:"setup",caseToken:"TOK_SECRET_999",nested:{authHeader:"AUTH_SECRET"}})));',
        ],
        text=True,
    )
    redacted_obj = json.loads(node_out)
    assert redacted_obj == {"type": "setup", "caseToken": "[REDACTED]", "nested": {"authHeader": "[REDACTED]"}}

    recon_app = create_app(_make_settings(tmp_path / "recon"))
    with TestClient(recon_app) as c_rec:
        with c_rec.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard.test"}
        ) as ws1:
            ws1.send_json({"type": "setup", "callSid": "SB-1", "from": "SIM-REC"})
            r1 = ws1.receive_json()
            assert r1["type"] == "session_ready"
            cid, tok = r1["callerId"], r1["caseToken"]
            assert cid and tok
            ws1.send_json({"type": "dtmf", "digit": "2"})
            while True:
                if ws1.receive_json().get("type") == "text":
                    pass
                else:
                    continue
                break
        with c_rec.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard.test"}
        ) as ws2:
            ws2.send_json({"type": "setup", "callSid": "SB-2", "from": cid, "caseToken": tok})
            r2 = ws2.receive_json()
            assert r2["type"] == "session_ready" and r2["callerId"] == cid and r2["caseToken"] == tok
        assert c_rec.get(f"/api/case/{cid}").status_code == 403
        case_get = c_rec.get(f"/api/case/{cid}", headers={"X-Case-Token": tok}).json()
        assert "reset_token" not in case_get["session"] and "caseToken" not in json.dumps(case_get)


def _recv_until_last_local(ws) -> list[dict]:
    out = []
    while True:
        frame = ws.receive_json()
        out.append(frame)
        if frame.get("type") == "text" and frame.get("last") is True:
            break
    return out


def test_gate12_live_catalog_private_hud_line_gating_and_battery_end(tmp_path: Path) -> None:
    import json
    from app.db import MysteryDB
    from app.llm import StreamEvent
    from app.tools import MysteryToolExecutor

    op_tok = "op_gate12_sb_secret_32chars_ok"
    auth_tok = "tok_gate12_sb_secret_32chars_ok"

    # 1. Production guard rejects <24 char operator token & /twiml rejects >16KB body with 413
    bad_cfg = _make_settings(
        tmp_path,
        twilio_account_sid="AC" + "2" * 32,
        twilio_auth_token=auth_tok,
        twilio_phone_number="+14158900000",
        require_twilio_signature=True,
        enable_outbound_calls=True,
        outbound_operator_token="too_short",
    )
    with pytest.raises(ValueError, match="24 characters"):
        with TestClient(create_app(bad_cfg)):
            pass

    class _Gate12LLM:
        async def stream_turn(self, *, system_prompt, contents, tool_declarations, tool_runner):
            import inspect
            _ = await system_prompt() if inspect.iscoroutinefunction(system_prompt) else (system_prompt() if callable(system_prompt) else system_prompt)
            last_msg = contents[-1]["parts"][0]["text"].lower()
            if "june" in last_msg:
                await tool_runner("reveal_clue", {"clue_id": "C1", "discovery_note": "Opened before lightning"})
                yield StreamEvent(kind="text", text="Relay 4 opened three seconds early.", ttft_ms=11.0)
            else:
                await tool_runner("reveal_clue", {"clue_id": "C3", "discovery_note": "Nine minute gap"})
                yield StreamEvent(kind="text", text="A.", ttft_ms=10.0)
                yield StreamEvent(kind="text", text=" B.", ttft_ms=10.0)
            yield StreamEvent(kind="done", ttft_ms=11.0)

    cfg = _make_settings(tmp_path, outbound_operator_token=op_tok)
    app = create_app(cfg, llm_override=_Gate12LLM())
    with TestClient(app) as client:
        big_body = b"CallSid=" + b"S" * 17000
        assert client.post("/twiml", content=big_body, headers={"Content-Type": "application/x-www-form-urlencoded"}).status_code == 413

        with client.websocket_connect("/ws/hud") as pub_hud:
            pub_snap = pub_hud.receive_json()
            assert pub_snap["type"] == "snapshot"
            assert "history" not in pub_snap["session"]
            assert pub_snap["session"]["caller_id"] == "***"
            assert pub_snap["clueCatalog"]["C1"]["title"] == "Locked Clue C1"

            with client.websocket_connect(
                "/ws/sim", headers={"Origin": "https://switchboard.test"}
            ) as ws_sim:
                ws_sim.send_json({"type": "setup", "callSid": "SB-G12-1", "from": "SIM-NEW"})
                ready = ws_sim.receive_json()
                assert ready["type"] == "session_ready"
                cid, ctok = ready["callerId"], ready["caseToken"]

                with client.websocket_connect("/ws/hud/private") as priv_hud:
                    priv_hud.send_json({"type": "auth", "callerId": cid, "caseToken": ctok})
                    priv_snap = priv_hud.receive_json()
                    assert priv_snap["type"] == "snapshot" and priv_snap["clueCatalog"]["C1"]["title"] == "Locked Clue C1"

                    # Switch to Line 3 (June Park) and drain switch greeting HUD events before prompt
                    ws_sim.send_json({"type": "dtmf", "digit": "3"})
                    assert ws_sim.receive_json()["type"] == "play"
                    assert ws_sim.receive_json()["type"] == "config"
                    _recv_until_last_local(ws_sim)
                    for _ in range(10):
                        if priv_hud.receive_json().get("type") == "agent_done":
                            break

                    ws_sim.send_json({"type": "prompt", "voicePrompt": "June check relay C1", "last": True})
                    _recv_until_last_local(ws_sim)

                    saw_live_c1_catalog = False
                    saw_priv_done = False
                    for _ in range(25):
                        ev = priv_hud.receive_json()
                        if (
                            ev.get("type") == "tool_call"
                            and ev.get("clueCatalog", {}).get("C1", {}).get("title") != "Locked Clue C1"
                            and "before lightning" in ev.get("clueCatalog", {}).get("C1", {}).get("fact", "").lower()
                        ):
                            saw_live_c1_catalog = True
                        if ev.get("type") == "agent_done":
                            saw_priv_done = True
                            break
                    assert saw_live_c1_catalog is True and saw_priv_done is True

                    # Battery exhaustion shuts down gracefully with type=end
                    app.state.db._connect().execute(
                        "UPDATE caller_sessions SET remaining_seconds = 0 WHERE caller_id = ?", (cid,)
                    ).connection.commit()
                    ws_sim.send_json({"type": "prompt", "voicePrompt": "One more question", "last": True})
                    end_frames = []
                    for _ in range(10):
                        fr = ws_sim.receive_json()
                        end_frames.append(fr)
                        if fr.get("type") == "end":
                            break
                    assert any(f.get("type") == "end" and "battery-expired" in f.get("handoffData", "") for f in end_frames)

    # 2. Per-line clue/contradiction gating + prereq/stress requirement
    db_gate = MysteryDB(str(tmp_path / "gate12_lines.db"))
    db_gate.get_or_create_session("+15550197777")
    ex = MysteryToolExecutor(db=db_gate)
    import asyncio
    c1_wrong_line = asyncio.run(ex.execute("reveal_clue", {"clue_id": "C1"}, "+15550197777", active_line=1))
    assert c1_wrong_line["ok"] is False
    db_gate.set_active_line("+15550197777", 2)
    x1_no_prereq = asyncio.run(ex.execute("log_contradiction", {"contradiction_id": "X1", "summary": "missing prereq"}, "+15550197777", active_line=2))
    assert x1_no_prereq["ok"] is False
    db_gate.adjust_stress("+15550197777", 2, 30)  # raises Hal Okafor from 25 to 55
    x1_with_stress = asyncio.run(ex.execute("log_contradiction", {"contradiction_id": "X1", "summary": "clock mismatch"}, "+15550197777", active_line=2))
    assert x1_with_stress["ok"] is True


@pytest.mark.asyncio
async def test_gate12_wstoken_replay_commit_reconcile_and_f3_stress_cap(tmp_path: Path) -> None:
    import asyncio
    from app.cr_protocol import SwitchboardCallSession
    from app.db import MysteryDB
    from app.llm import StreamEvent

    auth_tok = "tok_gate12_sb_ws_32chars_valid"
    validator = RequestValidator(auth_tok)
    cfg = _make_settings(
        tmp_path,
        twilio_account_sid="AC" + "4" * 32,
        twilio_auth_token=auth_tok,
        twilio_phone_number="+14158900000",
        require_twilio_signature=True,
    )
    app = create_app(cfg)
    with TestClient(app) as client:
        ca_sb = "CA" + "5" * 32
        p_sb = {"AccountSid": cfg.twilio_account_sid, "CallSid": ca_sb, "Direction": "inbound", "From": "+14158902222", "To": "+14158900000"}
        sig_twiml = validator.compute_signature("https://switchboard.test/twiml", p_sb)
        twiml_resp = client.post("/twiml", data=p_sb, headers={"X-Twilio-Signature": sig_twiml})
        assert twiml_resp.status_code == 200
        root = ET.fromstring(twiml_resp.text)
        ws_tok = next(p.attrib["value"] for p in root.findall(".//Parameter") if p.attrib.get("name") == "wsToken")

        ws_sig = validator.compute_signature("https://switchboard.test/ws/call", {})
        with client.websocket_connect("/ws/call", headers={"X-Twilio-Signature": ws_sig}) as ws1:
            ws1.send_json({"type": "setup", "callSid": ca_sb, "from": "+14158902222", "to": cfg.twilio_phone_number, "direction": "inbound", "accountSid":cfg.twilio_account_sid, "customParameters": {"wsToken": ws_tok}})
            ws1.send_json({"type": "dtmf", "digit": "2"})
            assert ws1.receive_json()["type"] == "play"
            assert ws1.receive_json()["type"] == "config"
            _recv_until_last_local(ws1)

        with client.websocket_connect("/ws/call", headers={"X-Twilio-Signature": ws_sig}) as ws_rep:
            ws_rep.send_json({"type": "setup", "callSid": ca_sb, "from": "+14158902222", "to": cfg.twilio_phone_number, "direction": "inbound", "accountSid":cfg.twilio_account_sid, "customParameters": {"wsToken": ws_tok}})
            rej = ws_rep.receive_json()
            assert rej["token"] == "Expired or replayed call setup token."

    # B1/Astra _reconcile_history_version recovery + F3 once-per-turn +10 stress cap + DTMF greeting interrupt
    db = MysteryDB(str(tmp_path / "sb_reconcile.db"))

    class _StubWS:
        def __init__(self) -> None:
            self.frames: list[dict] = []

        async def send_json(self, payload: dict) -> None:
            self.frames.append(payload)

    class _NoopLLM:
        async def stream_turn(self, **_kw):
            yield StreamEvent(kind="text", text="Ok.")
            yield StreamEvent(kind="done")

    ws_stub = _StubWS()
    sess = SwitchboardCallSession(
        websocket=ws_stub,  # type: ignore[arg-type]
        db=db,
        settings=cfg,
        llm=_NoopLLM(),  # type: ignore[arg-type]
        broadcast_hud=lambda _p: asyncio.sleep(0),
        is_simulator=True,
    )
    await sess.handle_message({"type": "setup", "callSid": "SIM-REC-1", "from": "SIM-NEW"})
    # DTMF switch greeting sets _non_history_utterance_active; interrupt must not pollute history
    await sess.handle_message({"type": "dtmf", "digit": "1"})
    hist_before = list(sess.history)
    await sess.handle_message({"type": "interrupt", "utteranceUntilInterrupt": "Hold on", "durationUntilInterruptMs": 150})
    assert sess.history == hist_before
    # Second interrupt on the same turn adds 0 extra stress (once-per-turn +10 cap)
    stress_after_first = db.get_session(sess.caller_id)["stress"]["1"]
    await sess.handle_message({"type": "interrupt", "utteranceUntilInterrupt": "Still talking", "durationUntilInterruptMs": 120})
    assert db.get_session(sess.caller_id)["stress"]["1"] == stress_after_first

    # Simulate an in-flight commit that incremented DB history_version before session updated locally
    db.save_history(
        sess.caller_id,
        sess.history + [{"role": "user", "parts": [{"text": "probe"}]}, {"role": "model", "parts": [{"text": "reply"}]}],
        tick_seconds=10,
        expected_generation=sess.session_generation,
        expected_history_version=sess.history_version,
    )
    await sess.handle_message({"type": "interrupt", "utteranceUntilInterrupt": "Recovered", "durationUntilInterruptMs": 90})
    assert sess.session_stale is False



@pytest.mark.parametrize("number", ["", " ", "123", "+14155550101 ", "not-a-phone"])
def test_signed_startup_requires_an_exact_project_line(tmp_path, number):
    cfg = _make_settings(tmp_path, require_twilio_signature=True, twilio_phone_number=number,
                         twilio_auth_token="test-auth-token")
    with pytest.raises(ValueError, match="TWILIO_PHONE_NUMBER"), TestClient(create_app(cfg, llm_override=object())):
        pass


def test_signed_startup_needs_signing_secret(tmp_path):
    cfg = _make_settings(tmp_path, require_twilio_signature=True, twilio_phone_number="+14155550102",
                         twilio_auth_token="")
    with pytest.raises(ValueError, match="TWILIO_AUTH_TOKEN"), TestClient(create_app(cfg, llm_override=object())):
        pass


@pytest.mark.parametrize("account", ["", " ", "AC123", "AC"+"g"*32, "ZZ"+"1"*32])
def test_signed_startup_requires_project_account(tmp_path, account):
    cfg = _make_settings(tmp_path, require_twilio_signature=True, twilio_phone_number="+14155550102",
                         twilio_account_sid=account, twilio_auth_token="test-auth-token")
    with pytest.raises(ValueError, match="TWILIO_ACCOUNT_SID"), TestClient(create_app(cfg, llm_override=object())):
        pass


def test_signed_account_check_precedes_admission_and_persists_on_grant(tmp_path):
    import sqlite3
    from contextlib import closing
    account, other, line = "AC"+"1"*32, "AC"+"2"*32, "+14155550102"
    cfg = _make_settings(tmp_path, require_twilio_signature=True, twilio_phone_number=line,
                         twilio_account_sid=account, twilio_auth_token="test-auth-token")
    origin = cfg.public_base_url
    signer = RequestValidator(cfg.twilio_auth_token)
    sid = "CA"+"3"*32
    params = {"CallSid":sid, "To":line, "From":"+14155550101", "Direction":"inbound"}
    def issue(extra):
        data = {**params, **extra}
        sig = signer.compute_signature(origin+"/twiml", data)
        return client.post("/twiml", data=data, headers={"X-Twilio-Signature":sig})

    with TestClient(create_app(cfg, llm_override=object())) as client, closing(sqlite3.connect(cfg.db_path)) as conn:
        for invalid in ({}, {"AccountSid":other}, {"AccountSid":""}, {"AccountSid":account,"From":""}):
            assert "<Reject" in issue(invalid).text
        for table in ("admitted_call_digests", "inbound_calls", "twiml_handshakes"):
            assert not conn.execute(f"SELECT 1 FROM {table}").fetchone()
        result = issue({"AccountSid":account})
        assert "<ConversationRelay" in result.text
        assert conn.execute("SELECT account_sid FROM twiml_handshakes").fetchone() == (account,)
        from xml.etree import ElementTree
        grant = ElementTree.fromstring(result.text).find(".//Parameter[@name='wsToken']").attrib["value"]
        # A grant from another account must fail even with a matching setup header.
        with conn:
            conn.execute("UPDATE twiml_handshakes SET account_sid=?", (other,))
        signature = signer.compute_signature(origin+"/ws/call", {})
        with client.websocket_connect("/ws/call", headers={"X-Twilio-Signature":signature}) as ws:
            ws.send_json({"type":"setup", "accountSid":account, "callSid":sid, "direction":"inbound",
                          "from":params["From"], "to":line, "customParameters":{"wsToken":grant}})
            assert ws.receive_json()["token"] == "Call route not authorized."
