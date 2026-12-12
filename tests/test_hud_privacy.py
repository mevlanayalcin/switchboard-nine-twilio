"""Offline regressions for streamed request limits, spectator privacy and case rotation."""

import json
import sqlite3
import threading
from contextlib import closing
from functools import partial
from pathlib import Path
from urllib.parse import urlencode

import httpx
import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient
from twilio.request_validator import RequestValidator

from app import main
from app.config import Settings
from app.story import CLUES


@pytest.fixture
def client(tmp_path):
    settings = Settings(
        _env_file=None, public_base_url="https://test.invalid",
        db_path=str(tmp_path / "cases.sqlite"), twilio_auth_token="offline-" + "test-signing-key",
        twilio_account_sid="AC"+"0"*32, twilio_phone_number="+14155550102", require_twilio_signature=True, enable_outbound_calls=False, outbound_operator_token="",
    )
    with TestClient(main.create_app(settings, llm_override=object())) as local:
        yield local


@pytest.mark.parametrize("path", ["/twiml", "/connect-action", "/api/outbound-call"])
async def test_chunk_overflow_stops_before_parser_and_remainder(client, monkeypatch, path):
    def forbidden(*args, **kwargs):
        pytest.fail("over-limit input reached parser")

    monkeypatch.setattr(main, "parse_qsl", forbidden)
    monkeypatch.setattr(main.OutboundCallRequest, "model_validate_json", forbidden)

    async def chunks():
        yield b"x" * 16384
        yield b"!"
        pytest.fail("continued reading after crossing the limit")

    content_type = "application/json" if path.startswith("/api") else "application/x-www-form-urlencoded"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=client.app), base_url="https://test.invalid") as c:
        response = await c.post(path, content=chunks(), headers={"Content-Type": content_type})
    assert response.status_code == 413


def test_signed_boundary_and_decoded_duplicate_fields(client):
    params = {"AccountSid":client.app.state.settings.twilio_account_sid,"CallSid": "CA" + "a" * 32, "From": "+14155550123", "Padding": "", "Direction": "inbound", "To": "+14155550102"}
    params["Padding"] = "a" * (16384 - len(urlencode(params)))
    validator = RequestValidator(client.app.state.settings.twilio_auth_token)
    signature = validator.compute_signature("https://test.invalid/twiml", params)
    headers = {"Content-Type": "application/x-www-form-urlencoded", "X-Twilio-Signature": signature}
    raw = urlencode(params).encode()
    assert len(raw) == 16384
    assert client.post("/twiml", content=iter([raw[:7], raw[7:]]), headers=headers).status_code == 200
    for path in ("/twiml", "/connect-action"):
        for body in ("CallSid=first&Call%53id=second", "From=&From=second", "Direction=inbound&Direction=outbound"):
            assert client.post(path, content=body, headers=headers).status_code == 400


def publish(client, row, kind, **fields):
    state = client.app.state
    send = partial(state.hub.broadcast_for_session, {"type": kind, **fields}, db=state.db,
                   caller_id=row["caller_id"], expected_generation=row["session_generation"])
    assert client.portal.call(send)


def authenticate(ws, row):
    ws.send_json({"type": "auth", "callerId": row["caller_id"], "caseToken": row["reset_token"]})


def test_public_snapshot_replay_and_live_frames_are_allowlisted(client, monkeypatch):
    db = client.app.state.db
    row = db.create_unique_sim_session()
    cid = row["caller_id"]
    db.reveal_clue(cid, "C1", "private-note")
    db.save_verdict(cid, {"grade": "private-grade", "narrative": "private-verdict"})
    started, resume = threading.Event(), threading.Event()
    recent = db.list_recent_sessions

    def delayed(**kwargs):
        result = recent(**kwargs)
        started.set()
        assert resume.wait(3)
        return result

    monkeypatch.setattr(db, "list_recent_sessions", delayed)
    canaries = dict(callerId=cid, callSid="private-sid", utteranceUntilInterrupt="private-prefix",
                    fullText=CLUES["C1"]["fact"], digit="private-digit", extra={"verdict": "private-verdict"})
    with client.websocket_connect("/ws/hud") as public:
        assert started.wait(3)
        try:
            publish(client, row, "barge_in", **canaries)
        finally:
            resume.set()
        snapshot, replay = public.receive_json(), public.receive_json()
        assert snapshot["clueCatalog"]["C1"]["title"] == "Locked Clue C1"
        assert replay["type"] == "barge_in"
        publish(client, row, "agent_done", **canaries)
        client.portal.call(client.app.state.hub.broadcast_ephemeral_for_session, cid,
                           {"type": "agent_token", "token": "private-delta"}, 1)
        frames = [snapshot, replay]
        for kind in ("call_setup", "barge_in", "dtmf", "voice_switched", "call_disconnected"):
            publish(client, row, kind, **canaries)
            frame = public.receive_json()
            assert frame["type"] == kind
            frames.append(frame)
        for frame in frames:
            assert frame["session"]["caller_id"] == "***"
            assert frame["session"]["clues"] == [] and frame["session"]["verdict"] is None
            assert not {"callSid", "callerId", "sessionGeneration", "utteranceUntilInterrupt"} & frame.keys()
        wire = json.dumps(frames)
        for value in (cid, row["reset_token"], "private-", CLUES["C1"]["fact"]):
            assert value not in wire


def test_private_hud_scopes_replay_live_and_revokes_on_reset(client):
    state = client.app.state
    original, other = state.db.create_unique_sim_session(), state.db.create_unique_sim_session()
    cid, token = original["caller_id"], original["reset_token"]
    headers = {"X-Case-Token": token}
    path = f"/api/case/{cid}"
    state.db.reveal_clue(cid, "C1", "private-note")
    with client.websocket_connect("/ws/hud/private") as ws:
        authenticate(ws, original)
        snap = ws.receive_json()
        assert snap["clueCatalog"]["C1"]["fact"] == CLUES["C1"]["fact"]
        assert token not in json.dumps(snap)
        publish(client, other, "agent_done", fullText="wrong case")
        client.portal.call(state.hub.broadcast, {"type": "agent_done", "fullText": "unscoped"})
        publish(client, original, "barge_in", utteranceUntilInterrupt="verified-prefix")
        assert ws.receive_json()["utteranceUntilInterrupt"] == "verified-prefix"
        client.portal.call(state.hub.broadcast_ephemeral_for_session, cid, {"type": "agent_token", "token": "ok"}, 1)
        assert ws.receive_json()["token"] == "ok"
        reset = client.post(path + "/reset", headers=headers)
        assert reset.status_code == 200
        current = state.db.get_session(cid)
        publish(client, current, "agent_done", fullText="new generation")
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4403
    assert client.get(path, headers=headers).status_code == 403
    assert client.get(path, headers={"X-Case-Token": current["reset_token"]}).status_code == 200
    for wrong in (original, {**current, "reset_token": other["reset_token"]}):
        with client.websocket_connect("/ws/hud/private") as stale:
            authenticate(stale, wrong)
            with pytest.raises(WebSocketDisconnect):
                stale.receive_json()
    with client.websocket_connect("/ws/hud/private") as fresh:
        authenticate(fresh, current)
        assert fresh.receive_json()["sessionGeneration"] == 2
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/ws/hud?caller=example&token=forbidden") as legacy:
            legacy.receive_json()


def test_live_refresh_rejects_changed_token_even_with_same_generation(client):
    db = client.app.state.db
    row = db.create_unique_sim_session()
    with client.websocket_connect("/ws/hud/private") as ws:
        authenticate(ws, row)
        assert ws.receive_json()["type"] == "snapshot"
        with closing(sqlite3.connect(db.db_path)) as conn, conn:
            conn.execute("UPDATE caller_sessions SET reset_token=? WHERE caller_id=?",
                         ("rotated-fixture", row["caller_id"]))
        publish(client, row, "agent_done", fullText="changed-credential")
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4403


def test_private_replay_only_includes_verified_case(client, monkeypatch):
    db = client.app.state.db
    row, other = db.create_unique_sim_session(), db.create_unique_sim_session()
    checked, resume = threading.Event(), threading.Event()
    original = main._read_case

    def delayed(*args, **kwargs):
        result = original(*args, **kwargs)
        checked.set()
        assert resume.wait(3)
        return result

    monkeypatch.setattr(main, "_read_case", delayed)
    with client.websocket_connect("/ws/hud/private") as ws:
        authenticate(ws, row)
        assert checked.wait(3)
        try:
            publish(client, other, "agent_done", fullText="unrelated")
            publish(client, row, "agent_done", fullText="authorized")
        finally:
            resume.set()
        assert ws.receive_json()["type"] == "snapshot"
        assert ws.receive_json()["fullText"] == "authorized"


def test_rotation_outside_hub_revalidates_live_viewer(client):
    db = client.app.state.db
    row = db.create_unique_sim_session()
    with client.websocket_connect("/ws/hud/private") as ws:
        authenticate(ws, row)
        assert ws.receive_json()["type"] == "snapshot"
        current = db.reset_session(row["caller_id"])
        client.portal.call(client.app.state.hub.broadcast_ephemeral_for_session, row["caller_id"],
                           {"type": "agent_token", "token": "new-generation"}, current["session_generation"])
        publish(client, current, "agent_done", fullText="new-generation")
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


@pytest.mark.parametrize("change", ["reset", "delete"])
def test_pending_case_cannot_fall_back_or_cross_generation(client, monkeypatch, change):
    db = client.app.state.db
    row = db.create_unique_sim_session()
    other = db.create_unique_sim_session()
    db.reveal_clue(other["caller_id"], "C1", "other case")
    read = db.get_session
    entered, release = threading.Event(), threading.Event()

    def blocked(cid):
        result = read(cid)
        if not entered.is_set():
            entered.set()
            assert release.wait(3)
        return result

    monkeypatch.setattr(db, "get_session", blocked)
    with client.websocket_connect("/ws/hud/private") as ws:
        authenticate(ws, row)
        assert entered.wait(3)
        try:
            if change == "reset":
                fresh = db.reset_session(row["caller_id"])
                publish(client, fresh, "agent_done", fullText="rotated")
            else:
                with closing(sqlite3.connect(db.db_path)) as conn, conn:
                    conn.execute("DELETE FROM caller_sessions WHERE caller_id=?", (row["caller_id"],))
        finally:
            release.set()
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()


def test_rest_checks_the_row_it_returns(client, monkeypatch):
    db = client.app.state.db
    row = db.create_unique_sim_session()
    cid = row["caller_id"]
    read = db.get_session

    def rotate_before_read(caller):
        db.reset_session(caller)
        db.reveal_clue(caller, "C1", "new evidence")
        return read(caller)

    monkeypatch.setattr(db, "get_session", rotate_before_read)
    response = client.get(f"/api/case/{cid}", headers={"X-Case-Token": row["reset_token"]})
    assert response.status_code == 403 and CLUES["C1"]["fact"] not in response.text


def test_simulator_markup_hides_evidence_and_credentials():
    html = (Path(__file__).resolve().parents[1] / "static/index.html").read_text()
    for fragment in ("23:39", "Bay B", "4B", "?token=", "&token=", "?caller="):
        assert fragment not in html
    assert 'type: "auth"' in html and '"/ws/hud/private"' in html
    assert 'm.type === "end"' in html and "disconnectHandset(" in html
