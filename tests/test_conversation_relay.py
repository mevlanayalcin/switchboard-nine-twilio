"""End-to-end tests for DTMF voice switching, barge-in stress, clue tools, and callback memory."""

from __future__ import annotations

import asyncio
import inspect
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.llm import StreamEvent, sanitize_stream_chunk
from app.main import create_app
from app.story import CLUES


class FakeMysteryLLM:
    configured = True

    def __init__(self, slow_mode: bool = False) -> None:
        self.slow_mode = slow_mode
        self.seen_histories: list[list[dict[str, Any]]] = []
        self.seen_prompts: list[str] = []

    async def stream_turn(
        self,
        *,
        system_prompt: Any,
        contents: list[dict[str, Any]],
        tool_declarations: list[dict[str, Any]],
        tool_runner,
        max_tool_rounds: int = 3,
    ):
        self.seen_histories.append(json.loads(json.dumps(contents)))
        p0 = system_prompt() if callable(system_prompt) else system_prompt
        if inspect.isawaitable(p0):
            p0 = await p0
        self.seen_prompts.append(p0)
        last_user = contents[-1]["parts"][0]["text"].lower()

        if "patch me to hal" in last_user:
            await tool_runner("switch_extension", {"target_line": 2})
            # Re-evaluate callable system_prompt as real VertexStreamingClient does on round 2
            p1 = system_prompt() if callable(system_prompt) else system_prompt
            if inspect.isawaitable(p1):
                p1 = await p1
            self.seen_prompts.append(p1)
            chunks = ["Hal Okafor here on Line 2. What do you want?"]
        elif "bay b" in last_user or "hal" in last_user and "accuse" not in last_user:
            await tool_runner("reveal_clue", {"clue_id": "C3", "discovery_note": "Door log shows 23:39 key entry"})
            await tool_runner("log_contradiction", {"contradiction_id": "X1", "summary": "Rain story false"})
            chunks = ["Look, the rain was coming down sideways! ", "That log clock must be wrong."]
        elif "accuse line 2" in last_user or "accuse line 1" in last_user:
            accused = 1 if "accuse line 1" in last_user else 2
            res = await tool_runner("submit_final_verdict", {"accused_line": accused, "reasoning": "Bay B key log"})
            chunks = [res.get("narrative") or res.get("message", "Locked")]
        elif self.slow_mode:
            chunks = ["Check the relay strip chart ", "before blaming my dispatch desk."]
        else:
            chunks = ["Relay four opened right before midnight."]

        for idx, ch in enumerate(chunks):
            if self.slow_mode and idx > 0:
                await asyncio.sleep(0.25)
            yield StreamEvent(kind="text", text=sanitize_stream_chunk(ch), ttft_ms=10.0)
        yield StreamEvent(kind="done", ttft_ms=10.0, total_ms=20.0)


def _recv_until_last(ws) -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    while True:
        m = ws.receive_json()
        frames.append(m)
        if m.get("type") == "text" and m.get("last") is True:
            return frames


def test_dtmf_voice_switch_evidence_and_callback_persistence(tmp_path: Path) -> None:
    op_tok = "op-reset-secret-123"
    cfg = Settings(
        db_path=str(tmp_path / "sb.db"),
        require_twilio_signature=False,
        outbound_operator_token=op_tok,
    )
    app = create_app(cfg, llm_override=FakeMysteryLLM(slow_mode=False))

    with TestClient(app) as client:
        # First call discovers C3 + X1 on Line 2
        with client.websocket_connect("/ws/call") as ws:
            ws.send_json({"type": "setup", "sessionId": "VX1", "callSid": "SB1", "from": "+15550198901"})
            ws.send_json({"type": "dtmf", "digit": "2"})
            play_msg = ws.receive_json()
            assert play_msg["type"] == "play"
            assert "patch-click.wav" in play_msg["source"]

            cfg_msg = ws.receive_json()
            assert cfg_msg["type"] == "config"
            assert cfg_msg["language"]["voice"] == "UgBBYS2sOqTuMpoF3BR0-v4_turbo"
            greet_frames = _recv_until_last(ws)
            assert "Hal Okafor" in "".join(f["token"] for f in greet_frames if f["type"] == "text")

            ws.send_json({"type": "prompt", "voicePrompt": "Why did Hal enter Bay B?", "last": True})
            reply_frames = _recv_until_last(ws)
            assert "rain" in "".join(f["token"] for f in reply_frames if f["type"] == "text").lower()

        # Unauthenticated GET fails closed 403; authenticated GET redacts locked clues/contradictions and masks phone
        assert client.get("/api/case/+15550198901").status_code == 403
        pre_case = client.get("/api/case/+15550198901", headers={"X-Operator-Token": op_tok}).json()
        assert pre_case["clueCatalog"]["C1"]["title"] == "Locked Clue C1"
        assert pre_case["clueCatalog"]["C1"]["fact"] == "Locked — interrogate suspects"
        assert pre_case["contradictionCatalog"]["X2"]["title"] == "Locked Contradiction X2"
        assert "nine minutes" in pre_case["clueCatalog"]["C3"]["fact"]
        assert "***-8901" in pre_case["session"]["caller_id"]
        assert "+15550198901" not in pre_case["session"]["caller_id"]

        # Second call from SAME Caller ID remembers Line 2 & clue count & unlocks one-shot verdict
        with client.websocket_connect("/ws/call") as ws2:
            ws2.send_json({"type": "setup", "sessionId": "VX2", "callSid": "SB2", "from": "+15550198901"})
            re_cfg = ws2.receive_json()
            assert re_cfg["type"] == "config"
            assert re_cfg["language"]["voice"] == "UgBBYS2sOqTuMpoF3BR0-v4_turbo"
            recap_frames = _recv_until_last(ws2)
            recap = "".join(f["token"] for f in recap_frames if f["type"] == "text")
            assert "1 clues" in recap

            ws2.send_json({"type": "prompt", "voicePrompt": "I accuse line 2 Hal Okafor.", "last": True})
            verdict_frames = _recv_until_last(ws2)
            assert "A_CASE_CLOSED" in "".join(f["token"] for f in verdict_frames if f["type"] == "text")

            # One-shot verdict lock: second accusation must NOT overwrite first verdict
            ws2.send_json({"type": "prompt", "voicePrompt": "Actually accuse line 1 Mara.", "last": True})
            locked_frames = _recv_until_last(ws2)
            assert "already locked" in "".join(f["token"] for f in locked_frames if f["type"] == "text").lower()

        assert client.get("/api/case/+15550198901").status_code == 403
        case_resp = client.get("/api/case/+15550198901", headers={"X-Operator-Token": op_tok}).json()
        assert case_resp["session"]["verdict"]["solved"] is True
        # Public GET must never expose reset/case tokens
        assert "caseToken" not in case_resp
        assert "reset_token" not in case_resp["session"]

        # Unauthenticated / wrong-token / cross-caller resets fail 403; operator token succeeds
        assert client.post("/api/case/+15550198901/reset").status_code == 403
        assert client.post("/api/case/+15550198901/reset", headers={"X-Case-Token": "wrong"}).status_code == 403
        ok_reset = client.post(
            "/api/case/+15550198901/reset",
            headers={"X-Operator-Token": op_tok},
        )
        assert ok_reset.status_code == 200
        assert ok_reset.json()["session"]["verdict"] is None


def test_barge_in_raises_stress_and_truncates_history(tmp_path: Path) -> None:
    op_tok = "op-barge-secret-token-24chars"
    cfg = Settings(
        db_path=str(tmp_path / "sb_barge.db"),
        require_twilio_signature=False,
        outbound_operator_token=op_tok,
    )
    fake = FakeMysteryLLM(slow_mode=True)
    app = create_app(cfg, llm_override=fake)

    with TestClient(app) as client:
        with client.websocket_connect("/ws/call") as ws:
            ws.send_json({"type": "setup", "sessionId": "VXB", "callSid": "SBB", "from": "+15550198999"})
            ws.send_json({"type": "prompt", "voicePrompt": "Who tripped relay four?", "last": True})
            tok1 = ws.receive_json()
            assert tok1["type"] == "text" and tok1["last"] is False

            ws.send_json({"type": "interrupt", "utteranceUntilInterrupt": "Check the relay", "durationUntilInterruptMs": 320})
            ws.send_json({"type": "prompt", "voicePrompt": "Answer directly!", "last": True})
            _recv_until_last(ws)

        assert client.get("/api/case/+15550198999").status_code == 403
        case = client.get("/api/case/+15550198999", headers={"X-Operator-Token": op_tok}).json()["session"]
        assert case["barge_in_count"] == 1
        assert case["stress"]["1"] == 35  # 25 base + 10 barge-in stress
        assert fake.seen_histories[1][1]["parts"][0]["text"] == "Check the relay"


def test_verbal_switch_extension_swaps_prompt_and_outbound_identity(tmp_path: Path) -> None:
    cfg = Settings(db_path=str(tmp_path / "sb_switch.db"), require_twilio_signature=False)
    fake = FakeMysteryLLM()
    app = create_app(cfg, llm_override=fake)

    assert "nine minutes" in CLUES["C3"]["fact"]

    with TestClient(app) as client:
        app.state.db.record_outbound_call("SB-OUT-1", "+14158907777")
        with client.websocket_connect("/ws/call") as ws:
            ws.send_json(
                {
                    "type": "setup",
                    "sessionId": "VX-OUT",
                    "callSid": "SB-OUT-1",
                    "from": "+14158900000",
                    "to": "+14158907777",
                    "direction": "outbound-api",
                }
            )
            ws.send_json({"type": "prompt", "voicePrompt": "Patch me to Hal please", "last": True})
            play_msg = ws.receive_json()
            assert play_msg["type"] == "play"
            cfg_msg = ws.receive_json()
            assert cfg_msg["type"] == "config"
            reply = _recv_until_last(ws)
            assert "Hal Okafor" in "".join(f["token"] for f in reply if f["type"] == "text")

        # Prompt must have refreshed from Mara (Line 1) to Hal (Line 2) mid-turn
        assert "Mara Vance" in fake.seen_prompts[0]
        assert "Hal Okafor" in fake.seen_prompts[1]
        # Session was keyed under target caller +14158907777, not Twilio sender +14158900000
        sess_target = app.state.db.get_or_create_session("+14158907777")
        assert sess_target["active_line"] == 2
        assert sess_target["turn_count"] == 1

        # Anonymous callers get unique ANON- IDs; simulator cannot touch +14158907777
        with client.websocket_connect("/ws/call") as ws_anon1, client.websocket_connect("/ws/call") as ws_anon2:
            ws_anon1.send_json({"type": "setup", "callSid": "SB-ANON-0001", "from": "anonymous"})
            ws_anon1.send_json({"type": "dtmf", "digit": "*"})
            _recv_until_last(ws_anon1)
            ws_anon2.send_json({"type": "setup", "callSid": "SB-ANON-0002", "from": "restricted"})
            ws_anon2.send_json({"type": "dtmf", "digit": "*"})
            _recv_until_last(ws_anon2)
        # Two-client simulator takeover isolation & token-gated resume
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws_sim_a:
            ws_sim_a.send_json({"type": "setup", "callSid": "SB-SIM-A", "from": "+14158907777"})
            ready_a = ws_sim_a.receive_json()
            assert ready_a["type"] == "session_ready"
            sim_a_id, sim_a_token = ready_a["callerId"], ready_a["caseToken"]
            assert sim_a_id.startswith("SIM-") and sim_a_id != "+14158907777"
            ws_sim_a.send_json({"type": "dtmf", "digit": "3"})
            _recv_until_last(ws_sim_a)

        # Client B tries to hijack Client A's SIM ID without valid caseToken -> forced new isolated SIM ID
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws_sim_b:
            ws_sim_b.send_json({"type": "setup", "callSid": "SB-SIM-B", "from": sim_a_id, "caseToken": "wrong"})
            ready_b = ws_sim_b.receive_json()
            sim_b_id, sim_b_token = ready_b["callerId"], ready_b["caseToken"]
            assert sim_b_id != sim_a_id and sim_b_token != sim_a_token
            ws_sim_b.send_json({"type": "dtmf", "digit": "2"})
            _recv_until_last(ws_sim_b)

        # Non-ASCII caseToken in WS setup fails closed to a fresh isolated SIM- session (never TypeError 500)
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws_nonascii:
            ws_nonascii.send_json({"type": "setup", "callSid": "SB-SIM-NA", "from": sim_a_id, "caseToken": "tökén-é"})
            ready_na = ws_nonascii.receive_json()
            assert ready_na["callerId"] != sim_a_id and ready_na["caseToken"] != sim_a_token

        # Client A reconnects WITH sim_a_id + sim_a_token -> resumes Line 3
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws_sim_a2:
            ws_sim_a2.send_json({"type": "setup", "callSid": "SB-SIM-A2", "from": sim_a_id, "caseToken": sim_a_token})
            ready_a2 = ws_sim_a2.receive_json()
            assert ready_a2["callerId"] == sim_a_id
            re_cfg = ws_sim_a2.receive_json()
            assert re_cfg["type"] == "config" and re_cfg["language"]["voice"] == "Fahco4VZzobUeiPqni1S-v4_turbo"

        assert app.state.db.get_or_create_session("+14158907777")["active_line"] == 2
        assert app.state.db.get_or_create_session(sim_a_id)["active_line"] == 3
        assert app.state.db.get_or_create_session(sim_b_id)["active_line"] == 2
        sessions = {s["caller_id"] for s in app.state.db.list_recent_sessions(limit=20)}
        assert len([c for c in sessions if c.startswith("ANON-")]) == 2
        # Cross-caller & non-ASCII HTTP reset denials return 403 (never 500)
        assert client.post(f"/api/case/{sim_a_id}/reset", headers={"X-Case-Token": sim_b_token}).status_code == 403
        assert client.post(f"/api/case/{sim_a_id}/reset", headers=[(b"x-case-token", b"t\xe9st")]).status_code == 403
        assert client.post("/api/case/+14158907777/reset", headers={"X-Case-Token": sim_a_token}).status_code == 403

        # Atomic token rotation: resetting invalidates old sim_a_token so concurrent stale resume cannot fetch rotated token
        rot_resp = client.post(f"/api/case/{sim_a_id}/reset", headers={"X-Case-Token": sim_a_token})
        assert rot_resp.status_code == 200
        assert app.state.db.authorize_and_resume_sim_session(sim_a_id, sim_a_token, "SB-STALE") is None
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws_stale:
            ws_stale.send_json({"type": "setup", "callSid": "SB-STALE-2", "from": sim_a_id, "caseToken": sim_a_token})
            ready_stale = ws_stale.receive_json()
            assert ready_stale["callerId"] != sim_a_id


@pytest.mark.asyncio
async def test_atomic_verdict_lock_and_validation(tmp_path: Path) -> None:
    from app.db import MysteryDB
    from app.tools import MysteryToolExecutor

    db = MysteryDB(str(tmp_path / "verdict_lock.db"))
    executor = MysteryToolExecutor(db=db)
    for invalid_arg in ({}, {"accused_line": "not-a-number"}, {"accused_line": True}, {"accused_line": 1.9}, {"accused_line": "2"}):
        res_bad = await executor.execute("submit_final_verdict", invalid_arg, "+14158905555")
        assert res_bad["ok"] is False
    assert db.get_or_create_session("+14158905555")["verdict"] is None

    r1, r2 = await asyncio.gather(
        executor.execute("submit_final_verdict", {"accused_line": 2, "reasoning": "a"}, "+14158905555"),
        executor.execute("submit_final_verdict", {"accused_line": 1, "reasoning": "b"}, "+14158905555"),
    )
    # Exactly one concurrent submission wins and locks the case
    assert int("grade" in r1) + int("grade" in r2) == 1
    assert int(bool(r1.get("already_submitted"))) + int(bool(r2.get("already_submitted"))) == 1


@pytest.mark.asyncio
async def test_surrogate_ws_setup_hud_allowlist_and_multiconnection_races(tmp_path: Path) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from unittest.mock import AsyncMock
    from app.config import Settings
    from app.cr_protocol import SwitchboardCallSession
    from app.db import MysteryDB
    from app.story import evaluate_verdict

    # 1. JSON-decoded unpaired surrogate in WS /ws/sim setup fails closed to a fresh isolated session
    app = create_app(
        Settings(
            db_path=str(tmp_path / "surr.db"),
            require_twilio_signature=False,
            public_base_url="https://switchboard-voice.94-237-97-125.sslip.io",
        ),
        llm_override=FakeMysteryLLM(),
    )
    with TestClient(app) as client:
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws1:
            ws1.send_json({"type": "setup", "callSid": "SB-SUR-1", "from": "SIM-SEED"})
            ready1 = ws1.receive_json()
        with client.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws2:
            # Raw JSON \ud800 decodes to an unpaired surrogate str in Python; must fail closed to a fresh SIM session
            ws2.send_text('{"type": "setup", "callSid": "SB-SUR-2", "from": "' + ready1["callerId"] + '", "caseToken": "\\ud800"}')
            ready2 = ws2.receive_json()
            assert ready2["callerId"] != ready1["callerId"]

    # 2. HUD broadcast allowlist: never forward raw args, discovery_note, reasoning, caseToken, or arbitrary info keys
    hud_events: list[dict] = []

    class _FakeWS:
        send_json = AsyncMock()

    async def _cap_hud(ev: dict) -> None:
        hud_events.append(ev)

    db_hud = MysteryDB(str(tmp_path / "hud.db"))
    session = SwitchboardCallSession(
        websocket=_FakeWS(),  # type: ignore[arg-type]
        db=db_hud,
        settings=Settings(db_path=str(tmp_path / "hud.db"), require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_hud,
        is_simulator=True,
    )
    await session.handle_message({"type": "setup", "callSid": "SB-HUD-1", "from": "SIM-HUD"})
    await session.tool_executor.execute(
        "reveal_clue",
        {"clue_id": "C1", "discovery_note": "PRIVATE_NOTE_DO_NOT_BROADCAST"},
        session.caller_id,
        expected_generation=session.session_generation,
    )
    await session.tool_executor.execute(
        "log_contradiction",
        {"contradiction_id": "X1", "summary": "PRIVATE_CONTRA_DO_NOT_BROADCAST"},
        session.caller_id,
        expected_generation=session.session_generation,
    )
    await session.tool_executor.execute(
        "submit_final_verdict",
        {"accused_line": 2, "reasoning": "PRIVATE_REASONING_DO_NOT_BROADCAST"},
        session.caller_id,
        expected_generation=session.session_generation,
    )
    await session.handle_message({"type": "info", "code": "9001", "description": "notice", "secretToken": "LEAK_ME"})
    await session.close()
    serialized_hud = json.dumps(hud_events)
    assert "PRIVATE_NOTE_DO_NOT_BROADCAST" not in serialized_hud
    assert "PRIVATE_CONTRA_DO_NOT_BROADCAST" not in serialized_hud
    assert "PRIVATE_REASONING_DO_NOT_BROADCAST" not in serialized_hud
    assert "LEAK_ME" not in serialized_hud
    assert "reset_token" not in serialized_hud
    assert "caseToken" not in serialized_hud

    # 3. Multi-connection SQLite race: authorize_and_resume_sim_session vs authorize_and_reset_session
    race_db_path = str(tmp_path / "race_sim.db")
    db_a, db_b = MysteryDB(race_db_path), MysteryDB(race_db_path)
    for _ in range(12):
        created = db_a.create_unique_sim_session("SB-RACE")
        cid = created["caller_id"]
        old_tok = created["reset_token"]
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_res = pool.submit(db_a.authorize_and_resume_sim_session, cid, old_tok, "SB-RES")
            f_rst = pool.submit(db_b.authorize_and_reset_session, cid, old_tok)
            resumed = f_res.result()
            reset_out = f_rst.result()
        assert reset_out is not None
        assert reset_out["session_generation"] == 2
        if resumed is not None:
            # Must NEVER return post-reset token or generation 2!
            assert resumed["session_generation"] == 1
            assert resumed["reset_token"] == old_tok
            assert resumed["reset_token"] != reset_out["reset_token"]

    # 4. Stale-generation mutations & verdict evaluation are rejected cleanly after reset
    gen2 = db_a.authorize_and_reset_session(cid, db_a.get_session(cid)["reset_token"])  # type: ignore[index]
    assert gen2 is not None and gen2["session_generation"] == 3
    stale_gen = 2
    assert db_b.reveal_clue(cid, "C1", "late clue", expected_generation=stale_gen)["stale_generation"] is True
    assert db_b.log_contradiction(cid, "X1", "late contra", expected_generation=stale_gen)["stale_generation"] is True
    assert db_b.adjust_stress(cid, 2, 20, expected_generation=stale_gen)["stale_generation"] is True
    assert db_b.save_verdict_once(cid, {"grade": "A"}, expected_generation=stale_gen) is False
    late_eval = db_b.evaluate_and_save_verdict_once(cid, 2, "stale reason", evaluate_verdict, expected_generation=stale_gen)
    assert late_eval["stale_generation"] is True
    assert db_b.save_history(cid, [{"role": "user", "parts": [{"text": "stale"}]}], expected_generation=stale_gen) is None
    assert db_b.set_active_line(cid, 3, expected_generation=stale_gen) is None
    assert db_b.increment_barge_in(cid, expected_generation=stale_gen) is None
    current = db_a.get_session(cid)
    assert current is not None
    assert current["clues"] == [] and current["contradictions"] == [] and current["verdict"] is None
    assert current["active_line"] == 1 and current["turn_count"] == 0 and current["barge_in_count"] == 0

    # 5. Stale socket isolation: log_event with old generation is rejected, _apply_voice_config emits 0 frames,
    # and malformed _on_interrupt duration parses safely; plus same-generation history writer-version conflict check
    assert db_b.log_event(cid, "SB-STALE-EV", "dtmf", {"digit": "2"}, expected_generation=stale_gen) is False
    import sqlite3 as _sqlite3
    with _sqlite3.connect(race_db_path) as raw_con:
        ev_cnt = raw_con.execute("SELECT COUNT(*) FROM session_events WHERE caller_id = ?", (cid,)).fetchone()[0]
    assert ev_cnt == 0

    ws_stale_frames: list[dict] = []
    hud_stale_frames: list[dict] = []

    class _FakeCaptWS:
        async def send_json(self, p: dict) -> None:
            ws_stale_frames.append(p)

    async def _cap_stale_hud(p: dict) -> None:
        hud_stale_frames.append(p)

    s_live = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=db_a,
        settings=Settings(db_path=race_db_path, require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_stale_hud,
        is_simulator=True,
    )
    await s_live.handle_message({"type": "setup", "callSid": "SB-L1", "from": "SIM-OVERLAP"})
    ov_id = s_live.caller_id
    ov_tok = db_a.get_session(ov_id)["reset_token"]  # type: ignore[index]
    # Overlapping same-generation socket s_live2 saves history first (history_version 0 -> 1)
    s_live2 = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=db_b,
        settings=Settings(db_path=race_db_path, require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_stale_hud,
        is_simulator=True,
    )
    await s_live2.handle_message({"type": "setup", "callSid": "SB-L2", "from": ov_id, "caseToken": ov_tok})
    s_live2.history = [{"role": "user", "parts": [{"text": "newer_turn"}]}]
    await s_live2.close()
    assert db_a.get_session(ov_id)["history"][0]["parts"][0]["text"] == "newer_turn"  # type: ignore[index]
    # s_live still holds stale history_version=0; closing s_live must NOT clobber newer_turn
    s_live.history = [{"role": "user", "parts": [{"text": "older_stale_turn"}]}]
    await s_live.close()
    assert db_a.get_session(ov_id)["history"][0]["parts"][0]["text"] == "newer_turn"  # type: ignore[index]

    # Trigger reset and verify stale session _apply_voice_config & _on_dtmf refuse writes and emit zero config frames
    db_a.authorize_and_reset_session(ov_id, ov_tok)
    ws_stale_frames.clear()
    hud_stale_frames.clear()
    assert await s_live2._apply_voice_config(2, play_click=True) is False
    assert hud_stale_frames == [] and ws_stale_frames == []
    await s_live2.handle_message({"type": "dtmf", "digit": "3"})
    assert hud_stale_frames == []
    assert any("reset" in str(f.get("token", "")).lower() for f in ws_stale_frames)

    # 6. Multi-connection ThreadPoolExecutor races for evaluate_and_save_verdict_once, reveal_clue, log_contradiction, adjust_stress
    conc_db_path = str(tmp_path / "conc_ops.db")
    c_db1, c_db2 = MysteryDB(conc_db_path), MysteryDB(conc_db_path)
    c_sess = c_db1.create_unique_sim_session("SB-CONC")
    c_id = c_sess["caller_id"]
    with ThreadPoolExecutor(max_workers=4) as pool:
        f_clues = [
            pool.submit(c_db1.reveal_clue, c_id, "C1", "n1", 1),
            pool.submit(c_db2.reveal_clue, c_id, "C2", "n2", 1),
            pool.submit(c_db1.reveal_clue, c_id, "C3", "n3", 1),
            pool.submit(c_db2.log_contradiction, c_id, "X1", "x1", 1),
            pool.submit(c_db1.log_contradiction, c_id, "X2", "x2", 1),
            pool.submit(c_db2.adjust_stress, c_id, 2, 10, 1),
            pool.submit(c_db1.adjust_stress, c_id, 2, 15, 1),
        ]
        for fut in f_clues:
            assert fut.result()["ok"] is True
        v_futs = [
            pool.submit(c_db1.evaluate_and_save_verdict_once, c_id, 2, "reason1", evaluate_verdict, 1),
            pool.submit(c_db2.evaluate_and_save_verdict_once, c_id, 1, "reason2", evaluate_verdict, 1),
        ]
        v_res = [f.result() for f in v_futs]
    assert sum(1 for r in v_res if "grade" in r) == 1
    assert sum(1 for r in v_res if r.get("already_submitted")) == 1
    final_c = c_db1.get_session(c_id)
    assert final_c is not None
    assert {c["clue_id"] for c in final_c["clues"]} == {"C1", "C2", "C3"}
    assert {x["contradiction_id"] for x in final_c["contradictions"]} == {"X1", "X2"}
    assert int(final_c["stress"]["2"]) == 60  # default 35 + 10 + 15

    # 7. Recursive redact_session_for_hud, scalar container guards, switch_extension failure,
    # active-turn reset abort, history-conflict staleness, and non-finite (inf/1e309) _on_interrupt guards
    from app.cr_protocol import _sanitize_cr_event_payload, redact_session_for_hud
    from app.tools import sanitize_tool_hud_result
    scrubbed = redact_session_for_hud({
        "caller_id": "+15550109999",
        "clues": [{"clue_id": "C1", "found_at": {"nested": "LEAK"}}],
        "stress": {"1": 20, "2": 35, "3": 15, "extra_secret": 99},
        "verdict": {
            "solved": True,
            "grade": {"nested": "LEAK_GRADE"},
            "accused_line": 2,
            "true_saboteur": ["LEAK_SAB"],
            "narrative": {"nested": "LEAK_NARR"},
            "private_reasoning": "LEAK",
        },
        "last_ttft_ms": 10**400,
    })
    assert set(scrubbed["stress"].keys()) == {"1", "2", "3"}
    assert scrubbed["clues"][0]["found_at"] == ""
    assert scrubbed["verdict"]["grade"] == "" and scrubbed["verdict"]["true_saboteur"] == "" and scrubbed["verdict"]["narrative"] == ""
    assert scrubbed["last_ttft_ms"] is None
    assert "private_reasoning" not in scrubbed["verdict"]

    # Null/malformed collections & non-numeric active_line must never crash redaction
    scrubbed_malformed = redact_session_for_hud({
        "caller_id": "+15550109999",
        "clues": None,
        "contradictions": "not-a-list",
        "active_line": "bad",
        "remaining_seconds": None,
    })
    assert scrubbed_malformed["clues"] == [] and scrubbed_malformed["contradictions"] == [] and scrubbed_malformed["active_line"] == 1
    assert _sanitize_cr_event_payload({"type": "info", "code": [1, 2], "description": {"nested": "bad"}}) == {"type": "info", "code": "", "description": ""}
    assert sanitize_tool_hud_result("reveal_clue", {"ok": True, "title": {"nested": "bad"}, "clue_id": "C1"}) == {"ok": True, "clue_id": "C1"}

    # switch_extension propagates False from stale on_switch_line
    from app.tools import MysteryToolExecutor
    res_sw_fail = await MysteryToolExecutor(db=c_db1, on_switch_line=AsyncMock(return_value=False)).execute("switch_extension", {"target_line": 2}, "+15550108888", expected_generation=1)
    assert res_sw_fail["ok"] is False and res_sw_fail["stale_generation"] is True and res_sw_fail["switched_voice"] is False

    # Active-turn reset mid-stream stops further token emission & leaves gen-2 untouched
    class _MidStreamResetLLM:
        async def stream_turn(self, **kwargs):
            yield StreamEvent(kind="text", text="Before reset ", ttft_ms=5.0)
            await asyncio.sleep(0.05)
            yield StreamEvent(kind="text", text="AFTER_RESET_SHOULD_NOT_EMIT", ttft_ms=5.0)
            yield StreamEvent(kind="done", ttft_ms=5.0, total_ms=20.0)

    mid_ws: list[dict] = []
    mid_hud: list[dict] = []

    class _CapMidWS:
        async def send_json(self, p: dict) -> None:
            mid_ws.append(p)

    async def _cap_mid_hud(p: dict) -> None:
        mid_hud.append(p)

    s_mid = SwitchboardCallSession(
        websocket=_CapMidWS(),  # type: ignore[arg-type]
        db=c_db1,
        settings=Settings(db_path=conc_db_path, require_twilio_signature=False),
        llm=_MidStreamResetLLM(),
        broadcast_hud=_cap_mid_hud,
        is_simulator=True,
    )
    await s_mid.handle_message({"type": "setup", "callSid": "SB-MID", "from": "SIM-MID"})
    mid_tok = c_db1.get_session(s_mid.caller_id)["reset_token"]  # type: ignore[index]
    await s_mid.handle_message({"type": "prompt", "voicePrompt": "speak slowly", "last": True})
    await asyncio.sleep(0.015)
    c_db2.authorize_and_reset_session(s_mid.caller_id, mid_tok)
    if s_mid.turn_task is not None:
        await s_mid.turn_task
    assert not any("AFTER_RESET_SHOULD_NOT_EMIT" in str(f.get("token", "")) for f in mid_ws)
    assert c_db1.get_session(s_mid.caller_id)["turn_count"] == 0  # type: ignore[index]

    s_live_err = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=c_db1,
        settings=Settings(db_path=conc_db_path, require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_stale_hud,
        is_simulator=False,
    )
    await s_live_err.handle_message({"type": "setup", "callSid": "SB-INT-BAD", "from": "+15550108888", "callType": {"nested": "LEAK_CT"}})
    await s_live_err.handle_message({"type": "prompt", "voicePrompt": {"nested": "LEAK_PROMPT"}, "turnState": ["LEAK_TS"], "last": False})
    await s_live_err.handle_message({"type": "dtmf", "digit": {"nested": "LEAK_DIGIT"}})
    assert "LEAK_CT" not in json.dumps(hud_stale_frames) and "LEAK_PROMPT" not in json.dumps(hud_stale_frames) and "LEAK_DIGIT" not in json.dumps(hud_stale_frames)
    await s_live_err.handle_message({"type": "interrupt", "utteranceUntilInterrupt": "hold", "durationUntilInterruptMs": "bad"})
    assert hud_stale_frames[-1]["durationUntilInterruptMs"] == 0
    await s_live_err.handle_message({"type": "interrupt", "utteranceUntilInterrupt": "inf", "durationUntilInterruptMs": float("inf")})
    assert hud_stale_frames[-1]["durationUntilInterruptMs"] == 0

    # History-version conflict on _on_interrupt rolls back barge_in, stress, history & session_events atomically
    before_conflict = c_db1.get_session("+15550108888")
    with _sqlite3.connect(conc_db_path) as raw_c:
        ev_before = raw_c.execute("SELECT COUNT(*) FROM session_events WHERE caller_id = '+15550108888'").fetchone()[0]
    hud_before_cnt = len(hud_stale_frames)
    s_live_err.history_version = 999
    await s_live_err.handle_message({"type": "interrupt", "utteranceUntilInterrupt": "conflict", "durationUntilInterruptMs": 50})
    assert s_live_err.session_stale is True
    assert len(hud_stale_frames) == hud_before_cnt  # no stale barge_in HUD emitted
    after_conflict = c_db1.get_session("+15550108888")
    with _sqlite3.connect(conc_db_path) as raw_c:
        ev_after = raw_c.execute("SELECT COUNT(*) FROM session_events WHERE caller_id = '+15550108888'").fetchone()[0]
    assert after_conflict is not None and before_conflict is not None
    assert after_conflict["barge_in_count"] == before_conflict["barge_in_count"]
    assert after_conflict["stress"] == before_conflict["stress"]
    assert ev_after == ev_before

    # Stale log_event suppression on info/error suppresses cr_info HUD broadcast
    s_live_err.session_stale = False
    s_live_err.session_generation = 999
    hud_before_info = len(hud_stale_frames)
    await s_live_err.handle_message({"type": "info", "code": "200", "description": "stale"})
    assert s_live_err.session_stale is True and len(hud_stale_frames) == hud_before_info

    # JSON 1e309, 5000-digit integer, deep nesting, simulator server callSid isolation,
    # zero stale HUD frames from tool/close/failed setup
    with TestClient(create_app(Settings(db_path=str(tmp_path / "sb_inf.db"), require_twilio_signature=False, public_base_url="https://switchboard-voice.94-237-97-125.sslip.io"), llm_override=FakeMysteryLLM())) as c_inf:
        with c_inf.websocket_connect("/ws/call") as ws_inf:
            ws_inf.send_json({"type": "setup", "callSid": "SB-INF-1", "from": "+15550107777"})
            ws_inf.send_text('{"type": "interrupt", "utteranceUntilInterrupt": "inf", "durationUntilInterruptMs": 1e309}')
            ws_inf.send_text('{"type": "info", "code": ' + ("9" * 5000) + "}")
            ws_inf.send_text("[" * 400 + "]" * 400)
            ws_inf.send_json({"type": "dtmf", "digit": "2"})
            assert ws_inf.receive_json()["type"] == "play"
        # /ws/sim ignores client-supplied CA-LIVE-123 callSid and assigns server-generated SIM-...
        with c_inf.websocket_connect("/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}) as ws_sim_id, c_inf.websocket_connect("/ws/hud") as ws_hud_id:
            snap = ws_hud_id.receive_json()
            assert snap["type"] == "snapshot"
            ws_sim_id.send_json({"type": "setup", "callSid": "CA-LIVE-123", "from": "SIM-ANY"})
            ready_sim = ws_sim_id.receive_json()
            assert ready_sim["type"] == "session_ready"
            ev_setup = ws_hud_id.receive_json()
            assert ev_setup["callSid"].startswith("SIM-") and ev_setup["callSid"] != "CA-LIVE-123"

    # Stale tool execution (with real on_state_change) & stale close() emit ZERO HUD frames
    tool_hud_zero: list[dict] = []
    async def _cap_tool_zero(p: dict) -> None:
        tool_hud_zero.append(p)
    s_stale_tool = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=c_db1,
        settings=Settings(db_path=conc_db_path, require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_tool_zero,
        is_simulator=True,
    )
    await s_stale_tool.handle_message({"type": "setup", "callSid": "CA-IGNORED", "from": "SIM-STALE-T"})
    st_cid = s_stale_tool.caller_id
    st_tok = c_db1.get_session(st_cid)["reset_token"]  # type: ignore[index]
    c_db2.authorize_and_reset_session(st_cid, st_tok)
    tool_hud_zero.clear()
    res_clue_st = await s_stale_tool.tool_executor.execute("reveal_clue", {"clue_id": "C1"}, st_cid, expected_generation=1)
    res_sw_st = await s_stale_tool.tool_executor.execute("switch_extension", {"target_line": 2}, st_cid, expected_generation=1)
    await s_stale_tool.close()
    assert res_clue_st["stale_generation"] is True and res_sw_st["stale_generation"] is True
    assert tool_hud_zero == []

    # Failed log_event during setup leaves setup_done=False and emits ZERO HUD frames
    fail_hud: list[dict] = []
    async def _cap_fail_hud(p: dict) -> None:
        fail_hud.append(p)
    s_fail_setup = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=c_db1,
        settings=Settings(db_path=conc_db_path, require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_fail_hud,
        is_simulator=False,
    )
    orig_log_ev = c_db1.log_event
    c_db1.log_event = lambda *a, **kw: False  # type: ignore[method-assign]
    try:
        await s_fail_setup.handle_message({"type": "setup", "callSid": "SB-FAIL-LOG", "from": "+15550106666"})
        await s_fail_setup.close()
        assert s_fail_setup.setup_done is False and fail_hud == []
    finally:
        c_db1.log_event = orig_log_ev  # type: ignore[method-assign]

    # 8. /ws/sim lone surrogate sessionId (\ud800) initializes cleanly, _emit_hud scrubs NaN/inf/surrogates,
    # and HubManager asyncio.Lock prevents delayed gen-1 HUD delivery after POST /reset gen-2 snapshot
    with TestClient(create_app(Settings(db_path=str(tmp_path / "sb_surr_sid.db"), require_twilio_signature=False, public_base_url="https://switchboard-voice.94-237-97-125.sslip.io"), llm_override=FakeMysteryLLM())) as c_surr_sid:
        with c_surr_sid.websocket_connect(
            "/ws/sim", headers={"Origin": "https://switchboard-voice.94-237-97-125.sslip.io"}
        ) as ws_surr_sid:
            ws_surr_sid.send_text('{"type": "setup", "sessionId": "\\ud800", "from": "SIM-SURR-SID"}')
            ready_surr = ws_surr_sid.receive_json()
            assert ready_surr["type"] == "session_ready" and ready_surr["callerId"].startswith("SIM-")

    clean_hud_frames: list[dict] = []

    async def _cap_clean_hud(ev: dict) -> None:
        json.dumps(ev, allow_nan=False).encode("utf-8")
        clean_hud_frames.append(ev)

    s_nan = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=c_db1,
        settings=Settings(db_path=conc_db_path, require_twilio_signature=False),
        llm=FakeMysteryLLM(),
        broadcast_hud=_cap_clean_hud,
        is_simulator=True,
    )
    await s_nan.handle_message({"type": "setup", "sessionId": "VX-SB-NAN", "from": "SIM-SB-NAN"})
    await s_nan._emit_hud("agent_done", {"fullText": "bad\ud800text", "character": "Mara", "ttftMs": float("nan")})
    assert clean_hud_frames[-1]["fullText"] == ""
    assert clean_hud_frames[-1]["ttftMs"] is None
    await s_nan._emit_hud("tool_call", {"tool": "reveal_clue", "result": {"ok": True, "clue_id": "C1", "arbitrary_nested": {"secret": "LEAK_SB"}}})
    assert clean_hud_frames[-1]["result"] == {"ok": True, "clue_id": "C1"}
    await s_nan._emit_hud("cr_info", {"payload": {"type": "info", "code": "200", "secretKey": "LEAK_SB_CR"}})
    assert set(clean_hud_frames[-1]["payload"].keys()) == {"type", "code", "description"}

    # Unregistered HUD events must be dropped & wrong nested scalar types in tool results must be discarded
    before_sb_unreg = len(clean_hud_frames)
    await s_nan._emit_hud("unregistered_event", {"secret": "LEAK", "text": "LEAK"})
    assert len(clean_hud_frames) == before_sb_unreg
    await s_nan._emit_hud(
        "tool_call",
        {
            "tool": "reveal_clue",
            "result": {
                "ok": "yes",
                "total_clues": True,
                "stress": False,
                "clue_id": 99,
                "solved": 1,
                "character": "Mara",
            },
        },
    )
    assert clean_hud_frames[-1]["result"] == {"character": "Mara"}

    # Verdict HUD sanitizer MUST NOT infer ok=True on wrongly typed ok; trusted producer supplies ok=True cleanly
    assert sanitize_tool_hud_result("submit_final_verdict", {"ok": "evil", "grade": "A_CASE_CLOSED", "solved": True}) == {
        "solved": True,
        "grade": "A_CASE_CLOSED",
    }
    await s_nan._emit_hud(
        "board_updated",
        {"tool": "submit_final_verdict", "result": {"ok": "evil", "grade": "A_CASE_CLOSED", "solved": True}},
    )
    assert "ok" not in clean_hud_frames[-1]["result"] and clean_hud_frames[-1]["result"]["grade"] == "A_CASE_CLOSED"
    await s_nan._emit_hud(
        "tool_call",
        {"tool": "submit_final_verdict", "result": {"ok": "evil", "grade": "A_CASE_CLOSED", "solved": True}},
    )
    assert "ok" not in clean_hud_frames[-1]["result"] and clean_hud_frames[-1]["result"]["grade"] == "A_CASE_CLOSED"

    # Strict non-bool integer & range checks for adjust_suspect_stress and switch_extension (must never raise on malformed args)
    strict_exec = MysteryToolExecutor(db=c_db1)
    before_strict = c_db1.get_session(c_id)
    assert before_strict is not None
    for bad_stress in (
        {},
        {"line_number": None, "delta": 5},
        {"line_number": True, "delta": 5},
        {"line_number": 1.5, "delta": 5},
        {"line_number": "2", "delta": 5},
        {"line_number": 9, "delta": 5},
        {"line_number": 2, "delta": True},
        {"line_number": 2, "delta": False},
        {"line_number": 2, "delta": 1.5},
        {"line_number": 2, "delta": float("inf")},
        {"line_number": 2, "delta": "10"},
        {"line_number": 2, "delta": 99},
    ):
        assert (await strict_exec.execute("adjust_suspect_stress", bad_stress, c_id))["ok"] is False
    for bad_switch in (
        {},
        {"target_line": None},
        {"target_line": True},
        {"target_line": False},
        {"target_line": 1.5},
        {"target_line": float("inf")},
        {"target_line": "2"},
        {"target_line": 9},
    ):
        assert (await strict_exec.execute("switch_extension", bad_switch, c_id))["ok"] is False
    after_strict = c_db1.get_session(c_id)
    assert after_strict is not None
    assert after_strict["stress"] == before_strict["stress"] and after_strict["active_line"] == before_strict["active_line"]

    # Superseding prompt cancelling turn BEFORE first token (without interrupt) must NOT leave empty model text in history
    class _SlowPreTokenMysteryLLM:
        configured = True

        def __init__(self) -> None:
            self.seen_histories: list[list[dict[str, Any]]] = []
            self.turn1_started = asyncio.Event()

        async def stream_turn(self, *, system_prompt: Any, contents: list[dict[str, Any]], tool_declarations: list[dict[str, Any]], tool_runner, max_tool_rounds: int = 3):
            self.seen_histories.append(json.loads(json.dumps(contents)))
            if len(self.seen_histories) == 1:
                self.turn1_started.set()
                await asyncio.sleep(1.0)
            yield StreamEvent(kind="text", text="Second line reply.", ttft_ms=5.0)
            yield StreamEvent(kind="done", ttft_ms=5.0, total_ms=10.0)

    slow_sb_llm = _SlowPreTokenMysteryLLM()
    s_sb_sup = SwitchboardCallSession(
        websocket=_FakeCaptWS(),  # type: ignore[arg-type]
        db=c_db1,
        settings=Settings(db_path=conc_db_path, require_twilio_signature=False),
        llm=slow_sb_llm,
        broadcast_hud=_cap_clean_hud,
        is_simulator=True,
    )
    await s_sb_sup.handle_message({"type": "setup", "sessionId": "VX-SB-SUP", "from": "SIM-SB-SUP"})
    await s_sb_sup.handle_message({"type": "prompt", "voicePrompt": "First question", "last": True})
    await asyncio.wait_for(slow_sb_llm.turn1_started.wait(), timeout=1.0)
    await s_sb_sup.handle_message({"type": "prompt", "voicePrompt": "Second question", "last": True})
    if s_sb_sup.turn_task is not None:
        await s_sb_sup.turn_task
    assert len(slow_sb_llm.seen_histories) == 2
    sb_h2 = slow_sb_llm.seen_histories[1]
    assert [m["role"] for m in sb_h2] == ["user", "model", "user"]
    assert all(str(p.get("text") or "").strip() != "" for m in sb_h2 for p in m["parts"])

    from app.main import HubManager
    import time

    # 9a. Differential-delay FIFO ordering test: gen-1 send takes 50x longer than gen-2 snapshot, yet arrives strictly in order
    class _DiffSpyWS:
        def __init__(self) -> None:
            self.frames: list[dict[str, Any]] = []
            self.done = asyncio.Event()

        async def accept(self) -> None:
            return None

        async def close(self, code: int = 1000) -> None:
            return None

        async def send_json(self, payload: dict[str, Any]) -> None:
            delay = 0.05 if payload.get("type") == "agent_done" else 0.001
            await asyncio.sleep(delay)
            self.frames.append(payload)
            if len(self.frames) >= 2:
                self.done.set()

    hub_fifo = HubManager(max_queue_size=16, send_timeout_sec=1.0)
    diff_ws = _DiffSpyWS()
    await hub_fifo.connect(diff_ws)  # type: ignore[arg-type]
    fifo_sess = c_db1.create_unique_sim_session("SB-FIFO")
    fifo_cid, fifo_tok = fifo_sess["caller_id"], fifo_sess["reset_token"]
    ev_ok = await hub_fifo.broadcast_for_session(
        {"type": "agent_done", "fullText": "delayed gen1"},
        db=c_db1,
        caller_id=fifo_cid,
        expected_generation=1,
    )
    rst_fifo = await hub_fifo.broadcast_reset_snapshot(
        db=c_db1,
        caller_id=fifo_cid,
        provided_token=fifo_tok,
        operator_authorized=False,
    )
    assert ev_ok is True and rst_fifo is not None and rst_fifo["session_generation"] == 2
    await asyncio.wait_for(diff_ws.done.wait(), timeout=1.0)
    await hub_fifo.close_all()
    assert [(f["type"], f["sessionGeneration"]) for f in diff_ws.frames] == [("agent_done", 1), ("snapshot", 2)]

    # 9b. Reset-first suppression test: once reset commits gen-2, delayed gen-1 broadcast_for_session returns False & enqueues 0 frames
    hub_rst = HubManager(max_queue_size=16, send_timeout_sec=1.0)
    rst_only_ws = _DiffSpyWS()
    await hub_rst.connect(rst_only_ws)  # type: ignore[arg-type]
    r_sess = c_db1.create_unique_sim_session("SB-RST-FIRST")
    r_cid, r_tok = r_sess["caller_id"], r_sess["reset_token"]
    rst_out = await hub_rst.broadcast_reset_snapshot(
        db=c_db1,
        caller_id=r_cid,
        provided_token=r_tok,
        operator_authorized=False,
    )
    late_ok = await hub_rst.broadcast_for_session(
        {"type": "agent_done", "fullText": "stale gen1"},
        db=c_db1,
        caller_id=r_cid,
        expected_generation=1,
    )
    assert rst_out is not None and rst_out["session_generation"] == 2
    assert late_ok is False
    await asyncio.sleep(0.03)
    await hub_rst.close_all()
    assert [(f["type"], f["sessionGeneration"]) for f in rst_only_ws.frames] == [("snapshot", 2)]

    # 9c. Stalled-viewer non-blocking & timeout/queue-overflow eviction test
    class _StalledWS:
        def __init__(self) -> None:
            self.closed = False
            self._release = asyncio.Event()

        async def accept(self) -> None:
            return None

        async def send_json(self, payload: dict[str, Any]) -> None:
            await self._release.wait()

        async def close(self, code: int = 1000) -> None:
            self.closed = True
            self._release.set()

    class _FastWS:
        def __init__(self) -> None:
            self.frames: list[dict[str, Any]] = []

        async def accept(self) -> None:
            return None

        async def send_json(self, payload: dict[str, Any]) -> None:
            self.frames.append(payload)

        async def close(self, code: int = 1000) -> None:
            return None

    # 9c-timeout: Independent send-timeout eviction test (queue size 64 guarantees overflow CANNOT occur)
    hub_timeout = HubManager(max_queue_size=64, send_timeout_sec=0.06)
    stalled_timeout_ws = _StalledWS()
    fast_timeout_ws = _FastWS()
    await hub_timeout.connect(stalled_timeout_ws)  # type: ignore[arg-type]
    await hub_timeout.connect(fast_timeout_ws)  # type: ignore[arg-type]
    st_t_sess = c_db1.create_unique_sim_session("SB-TIMEOUT")
    t_cid, t_tok = st_t_sess["caller_id"], st_t_sess["reset_token"]
    t0 = time.perf_counter()
    rst_to = await hub_timeout.broadcast_reset_snapshot(
        db=c_db1,
        caller_id=t_cid,
        provided_token=t_tok,
        operator_authorized=False,
    )
    elapsed_to = time.perf_counter() - t0
    assert rst_to is not None and rst_to["session_generation"] == 2
    assert elapsed_to < 0.15  # stalled viewer never blocks reset
    assert await hub_timeout.broadcast_for_session({"type": "dtmf", "digit": "2"}, db=c_db1, caller_id=t_cid, expected_generation=2) is True
    await asyncio.sleep(0.12)  # > send_timeout_sec (0.06s), with only 2 items << max_queue_size (64)
    assert await hub_timeout.broadcast_for_session({"type": "dtmf", "digit": "3"}, db=c_db1, caller_id=t_cid, expected_generation=2) is True
    await asyncio.sleep(0.02)
    assert stalled_timeout_ws not in hub_timeout.connections
    assert stalled_timeout_ws.closed is True
    assert fast_timeout_ws in hub_timeout.connections
    assert [(f["type"], f.get("digit")) for f in fast_timeout_ws.frames] == [("snapshot", None), ("dtmf", "2"), ("dtmf", "3")]
    await hub_timeout.close_all()

    # 9c-overflow: Independent queue-overflow eviction test (10.0s send_timeout_sec guarantees timeout CANNOT occur)
    hub_overflow = HubManager(max_queue_size=2, send_timeout_sec=10.0)
    stalled_ov_ws = _StalledWS()
    fast_ov_ws = _FastWS()
    await hub_overflow.connect(stalled_ov_ws)  # type: ignore[arg-type]
    await hub_overflow.connect(fast_ov_ws)  # type: ignore[arg-type]
    ov_sess = c_db1.create_unique_sim_session("SB-OVERFLOW")
    ov_cid, ov_tok = ov_sess["caller_id"], ov_sess["reset_token"]
    t1 = time.perf_counter()
    rst_ov = await hub_overflow.broadcast_reset_snapshot(
        db=c_db1,
        caller_id=ov_cid,
        provided_token=ov_tok,
        operator_authorized=False,
    )
    assert rst_ov is not None and rst_ov["session_generation"] == 2
    await asyncio.sleep(0)
    for overflow_i in range(4):
        assert await hub_overflow.broadcast_for_session(
            {"type": "dtmf", "digit": str(overflow_i)},
            db=c_db1,
            caller_id=ov_cid,
            expected_generation=2,
        ) is True
        await asyncio.sleep(0)
    elapsed_ov = time.perf_counter() - t1
    assert elapsed_ov < 0.15  # far below 10.0s timeout, proving eviction came strictly from queue overflow
    assert stalled_ov_ws not in hub_overflow.connections
    assert stalled_ov_ws.closed is True
    assert fast_ov_ws in hub_overflow.connections
    assert [(f["type"], f.get("digit")) for f in fast_ov_ws.frames] == [
        ("snapshot", None),
        ("dtmf", "0"),
        ("dtmf", "1"),
        ("dtmf", "2"),
        ("dtmf", "3"),
    ]
    await hub_overflow.close_all()

    # 9d. /ws/hud max_clients cap rejects excess connections cleanly
    class _CapStalledWS(_StalledWS):
        def __init__(self) -> None:
            super().__init__()
            self.close_code: int | None = None

        async def close(self, code: int = 1000) -> None:
            self.close_code = code
            await super().close(code)

    hub_cap = HubManager(max_clients=2)
    cap_1, cap_2, cap_3 = _FastWS(), _FastWS(), _CapStalledWS()
    assert await hub_cap.connect_with_snapshot(cap_1, lambda: {"type": "snapshot"}) is True  # type: ignore[arg-type]
    assert await hub_cap.connect_with_snapshot(cap_2, lambda: {"type": "snapshot"}) is True  # type: ignore[arg-type]
    assert await hub_cap.connect_with_snapshot(cap_3, lambda: {"type": "snapshot"}) is False  # type: ignore[arg-type]
    assert cap_3.closed is True and cap_3.close_code == 1008 and len(hub_cap.connections) == 2
    await hub_cap.close_all()

    # 9e. Slow DB snapshot/reset runs off event loop/lock while monotonic gen ordering prevents stale gen-1 overwrite
    hub_nb = HubManager(max_queue_size=16, send_timeout_sec=1.0)
    nb_ws = _FastWS()
    await hub_nb.connect(nb_ws)  # type: ignore[arg-type]

    def _slow_sb_snap() -> dict[str, Any]:
        time.sleep(0.25)
        return {"type": "snapshot"}

    snap_task = asyncio.create_task(hub_nb.connect_with_snapshot(_FastWS(), _slow_sb_snap))  # type: ignore[arg-type]
    await asyncio.sleep(0.02)
    t_b0 = time.perf_counter()
    await hub_nb.broadcast({"type": "dtmf", "digit": "1"})
    assert (time.perf_counter() - t_b0) < 0.08
    assert await snap_task is True

    race_sess = c_db1.create_unique_sim_session("SB-OFFLOOP-RACE")
    rc_id, rc_tok = race_sess["caller_id"], race_sess["reset_token"]
    nb_ws.frames.clear()
    orig_get = c_db1.get_session

    def _slow_get_session(cid: str):
        time.sleep(0.18)
        return orig_get(cid)

    c_db1.get_session = _slow_get_session  # type: ignore[method-assign]
    try:
        t_gen1 = asyncio.create_task(
            hub_nb.broadcast_for_session(
                {"type": "agent_done", "fullText": "stale gen1"},
                db=c_db1,
                caller_id=rc_id,
                expected_generation=1,
            )
        )
        await asyncio.sleep(0.02)
        rst_race = await hub_nb.broadcast_reset_snapshot(
            db=c_db1,
            caller_id=rc_id,
            provided_token=rc_tok,
            operator_authorized=False,
        )
        assert rst_race is not None and rst_race["session_generation"] == 2
        assert await t_gen1 is False
    finally:
        c_db1.get_session = orig_get  # type: ignore[method-assign]
    await asyncio.sleep(0.02)
    assert [(f["type"], f.get("sessionGeneration")) for f in nb_ws.frames] == [("snapshot", 2)]
    await hub_nb.close_all()


@pytest.mark.asyncio
async def test_switchboard_hud_finally_cleanup_and_vertex_failover_budget(tmp_path: Path) -> None:
    import httpx
    import time
    from app.llm import VertexStreamingClient
    from app.main import create_app

    # 1. /ws/hud receive error releases viewer slot via finally block
    app = create_app(Settings(db_path=str(tmp_path / "sb_fin.db"), require_twilio_signature=False))
    async with app.router.lifespan_context(app):
        ws_hud_route = next(r for r in app.routes if getattr(r, "path", "") == "/ws/hud")

        class _ErrHudWS:
            def __init__(self, target_app) -> None:
                self.app = target_app

            async def accept(self) -> None:
                return None

            async def send_json(self, payload: dict[str, Any]) -> None:
                return None

            async def receive_text(self) -> str:
                raise RuntimeError("boom_sb_recv")

            async def close(self, code: int = 1000) -> None:
                return None

        await ws_hud_route.endpoint(_ErrHudWS(app))  # type: ignore[arg-type]
        assert len(app.state.hub.connections) == 0

    # 2. Pending HUD capacity reservation + error release + replay + concurrent reset suppression
    from app.main import HubManager
    from app.db import MysteryDB

    res_db = MysteryDB(str(tmp_path / "sb_reset_race.db"))
    hub_res = HubManager(max_queue_size=16, send_timeout_sec=1.0, max_clients=1)
    ws_r1, ws_r2 = _ErrHudWS(app), _ErrHudWS(app)
    r1_frames: list[dict[str, Any]] = []

    class _CapSnapWS:
        def __init__(self) -> None:
            self.closed = False
            self.frames: list[dict[str, Any]] = []

        async def accept(self) -> None:
            return None

        async def send_json(self, payload: dict[str, Any]) -> None:
            self.frames.append(payload)

        async def close(self, code: int = 1000) -> None:
            self.closed = True

    c_r1, c_r2 = _CapSnapWS(), _CapSnapWS()

    def _slow_sb_snap() -> dict[str, Any]:
        time.sleep(0.18)
        return {"type": "snapshot"}

    t_r1 = asyncio.create_task(hub_res.connect_with_snapshot(c_r1, _slow_sb_snap))  # type: ignore[arg-type]
    await asyncio.sleep(0.02)
    assert await hub_res.connect_with_snapshot(c_r2, lambda: {"type": "snapshot"}) is False  # type: ignore[arg-type]
    assert c_r2.closed is True
    await hub_res.broadcast({"type": "dtmf", "digit": "3"})
    assert await t_r1 is True
    await asyncio.sleep(0.02)
    assert [(f["type"], f.get("digit")) for f in c_r1.frames] == [("snapshot", None), ("dtmf", "3")]
    await hub_res.close_all()

    hub_err = HubManager(max_clients=1)
    c_fail, c_ok = _CapSnapWS(), _CapSnapWS()

    def _fail_snap() -> dict[str, Any]:
        raise RuntimeError("snap_fail")

    assert await hub_err.connect_with_snapshot(c_fail, _fail_snap) is False  # type: ignore[arg-type]
    assert c_fail.closed is True
    assert await hub_err.connect_with_snapshot(c_ok, lambda: {"type": "snapshot"}) is True  # type: ignore[arg-type]
    await hub_err.close_all()

    # Concurrent resets: delayed Reset A (gen=2) finishes AFTER Reset B (gen=3); stale snapshot(gen=2) MUST be suppressed
    s_race = res_db.create_unique_sim_session("SB-CONC-RST")
    cid_rc, tok_rc = s_race["caller_id"], s_race["reset_token"]
    hub_rst_race = HubManager(max_queue_size=16, send_timeout_sec=1.0)
    ws_obs = _CapSnapWS()
    await hub_rst_race.connect(ws_obs)  # type: ignore[arg-type]
    orig_reset = res_db.authorize_and_reset_session
    call_num = 0

    def _delayed_first_reset(cid: str, tok: str, operator_authorized: bool = False):
        nonlocal call_num
        call_num += 1
        my_num = call_num
        res = orig_reset(cid, tok, operator_authorized=True)
        if my_num == 1:
            time.sleep(0.20)
        return res

    res_db.authorize_and_reset_session = _delayed_first_reset  # type: ignore[method-assign]
    try:
        t_ra = asyncio.create_task(
            hub_rst_race.broadcast_reset_snapshot(
                db=res_db, caller_id=cid_rc, provided_token=tok_rc, operator_authorized=True
            )
        )
        await asyncio.sleep(0.03)
        rb_res = await hub_rst_race.broadcast_reset_snapshot(
            db=res_db, caller_id=cid_rc, provided_token="", operator_authorized=True
        )
        ra_res = await t_ra
        assert rb_res is not None and rb_res["session_generation"] == 3
        assert ra_res is not None and ra_res["session_generation"] == 2
    finally:
        res_db.authorize_and_reset_session = orig_reset  # type: ignore[method-assign]
    await asyncio.sleep(0.02)
    assert [(f["type"], f.get("sessionGeneration")) for f in ws_obs.frames] == [("snapshot", 3)]
    await hub_rst_race.close_all()
    _ = (ws_r1, ws_r2, r1_frames)

    # 3. Two-ADC / two-model exact attempt order + non-starved fallback + clean-EOF empty stream failover
    adc1 = tmp_path / "adc1.json"
    adc2 = tmp_path / "adc2.json"
    adc1.write_text(
        json.dumps({"quota_project_id": "proj-1", "client_id": "cid1", "client_secret": "csec1", "refresh_token": "rtok1"}),
        encoding="utf-8",
    )
    adc2.write_text(
        json.dumps({"quota_project_id": "proj-2", "client_id": "cid2", "client_secret": "csec2", "refresh_token": "rtok2"}),
        encoding="utf-8",
    )

    class _SSEStream(httpx.AsyncByteStream):
        def __init__(self, chunks: list[bytes], delay: float = 0.0) -> None:
            self._chunks = chunks
            self._delay = delay

        async def __aiter__(self):
            for idx, ch in enumerate(self._chunks):
                if self._delay and (idx > 0 or not ch):
                    await asyncio.sleep(self._delay)
                if ch:
                    yield ch

    attempts_order: list[str] = []

    async def _two_adc_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "oauth2.googleapis.com" in url:
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        proj = "primary" if "proj-1" in url else "fallback"
        mod = "gemini-3.5-flash" if "gemini-3.5-flash" in url else "gemini-3.1-flash-lite"
        attempts_order.append(f"{proj}/{mod}")
        if (proj, mod) == ("primary", "gemini-3.5-flash"):
            return httpx.Response(
                200,
                stream=_SSEStream(
                    [b'data: {"candidates":[{"content":{"parts":[{"thought":true,"text":"hmm"}]}}]}\n\n', b""],
                    delay=0.6,
                ),
            )
        if (proj, mod) == ("fallback", "gemini-3.5-flash"):
            return httpx.Response(
                200,
                stream=_SSEStream([b'data: {"candidates":[{"content":{"parts":[{"thought":true,"text":"only thought"}]}}]}\n\n']),
            )
        if (proj, mod) == ("primary", "gemini-3.1-flash-lite"):
            return httpx.Response(429, json={"error": "rate_limited"})
        return httpx.Response(
            200,
            stream=_SSEStream([b'data: {"candidates":[{"content":{"parts":[{"text":"Line patched."}]}}]}\n\n']),
        )

    client = VertexStreamingClient(
        adc_primary=str(adc1),
        adc_fallback=str(adc2),
        primary_model="gemini-3.5-flash",
        fallback_model="gemini-3.1-flash-lite",
        first_part_timeout_sec=0.12,
        total_attempt_budget_sec=0.80,
    )
    client.http_client = httpx.AsyncClient(transport=httpx.MockTransport(_two_adc_handler))
    t0 = time.perf_counter()
    events = [
        ev
        async for ev in client.stream_turn(
            system_prompt="s",
            contents=[{"role": "user", "parts": [{"text": "hi"}]}],
            tool_declarations=[],
            tool_runner=lambda n, a: None,  # type: ignore[arg-type,return-value]
        )
    ]
    elapsed_failover = time.perf_counter() - t0
    await client.close()
    assert attempts_order == [
        "primary/gemini-3.5-flash",
        "fallback/gemini-3.5-flash",
        "primary/gemini-3.1-flash-lite",
        "fallback/gemini-3.1-flash-lite",
    ]
    assert elapsed_failover < 0.50
    assert "".join(e.text for e in events if e.kind == "text") == "Line patched."

    # 4. Total retry budget bounds all-stalled providers cleanly
    async def _all_stalled_handler(request: httpx.Request) -> httpx.Response:
        if "oauth2.googleapis.com" in str(request.url):
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        await asyncio.sleep(1.0)
        return httpx.Response(200, json={})

    client_stall = VertexStreamingClient(
        adc_primary=str(adc1),
        adc_fallback=str(adc2),
        primary_model="gemini-3.5-flash",
        fallback_model="gemini-3.1-flash-lite",
        first_part_timeout_sec=0.18,
        total_attempt_budget_sec=0.30,
    )
    client_stall.http_client = httpx.AsyncClient(transport=httpx.MockTransport(_all_stalled_handler))
    t1 = time.perf_counter()
    with pytest.raises(TimeoutError):
        async for _ in client_stall.stream_turn(
            system_prompt="s",
            contents=[{"role": "user", "parts": [{"text": "hi"}]}],
            tool_declarations=[],
            tool_runner=lambda n, a: None,  # type: ignore[arg-type,return-value]
        ):
            pass
    elapsed_stall = time.perf_counter() - t1
    await client_stall.close()
    assert elapsed_stall < 0.50
