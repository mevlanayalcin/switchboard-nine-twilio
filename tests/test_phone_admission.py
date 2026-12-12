"""Offline signed webhook and phone identity regressions. No network calls."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
import xml.etree.ElementTree as ET

from fastapi.testclient import TestClient
from twilio.request_validator import RequestValidator

from app.config import Settings
from app.db import MysteryDB
from app.main import create_app
from app.security import SlidingWindowRateLimiter, hash_token


def test_retry_and_consume_are_atomic_across_repositories(tmp_path):
    path = str(tmp_path / "grants.db")
    a, b = MysteryDB(path), MysteryDB(path)
    sid = "CA" + "1" * 32
    now = 1_800_000_000

    def grant(db, ts, source="+14155550101", call_id=sid):
        return db.admit_call(call_id, source, "+14155550102", "inbound", "",
                             hash_token(str(ts)), ts, max_daily=1)

    assert grant(a, now) == now + 300
    with ThreadPoolExecutor(4) as pool:
        retry = list(pool.map(lambda i: grant(a if i % 2 else b, now+i), range(1, 13)))
        assert retry == [now + 300] * 12
        assert grant(a, now + 1, "+14155550103") is None
        assert grant(b, now + 12, call_id="CA" + "2"*32) is None
        accepted = list(pool.map(lambda db: db.consume_twiml_handshake(sid, hash_token(str(now)), now+15), (a, b)))
    assert sum(row is not None for row in accepted) == 1
    assert grant(b, now+16) is None
    assert grant(a, now+1800) is None
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT count(*) FROM inbound_calls").fetchone()[0] == 1


def test_phone_grant_signed_retry_and_attested_case_isolation(tmp_path):
    origin = "https://game.example"
    secret = "offline-fixture"
    signer = RequestValidator(secret)
    cfg = Settings(public_base_url=origin, db_path=str(tmp_path/"game.db"),
                   twilio_auth_token=secret, twilio_account_sid="AC"+"0"*32, require_twilio_signature=True, twilio_phone_number="+14155550102")
    app = create_app(cfg)
    phone = "+14155550101"
    def headers(path, data):
        return {"X-Twilio-Signature": signer.compute_signature(origin + path, data)}

    with TestClient(app) as client:
        def issue(params):
            return client.post("/twiml", data=params, headers=headers("/twiml", params))
        assert issue({"CallSid": "invalid"}).status_code == 400
        for i, attestation in enumerate(("", "TN-Validation-Passed-B", "TN-Validation-Passed-A")):
            sid = "CA" + str(i) + "f" * 31
            data = {"AccountSid":cfg.twilio_account_sid, "CallSid": sid, "From": phone, "To": "+14155550102", "StirVerstat": attestation, "Direction": "inbound"}
            with closing(sqlite3.connect(cfg.db_path)) as conn, conn:
                conn.execute("UPDATE inbound_calls SET created_ts = created_ts - 10")
            response = issue(data)
            root = ET.fromstring(response.text)
            token = root.find(".//Parameter[@name='wsToken']").attrib["value"]
            assert response.content == issue(data).content
            with client.websocket_connect("/ws/call", headers=headers("/ws/call", {})) as ws:
                ws.send_json({"type": "setup", "accountSid":cfg.twilio_account_sid, "from": phone, "to":data["To"], "direction":"inbound", "callSid": sid, "customParameters": {"wsToken": token}})
                ws.send_json({"type": "dtmf", "digit": "2"})
                assert ws.receive_json()["type"] == "play"
            assert ET.fromstring(issue(data).text).find("./Reject") is not None
            assert (app.state.db.get_session(phone) is not None) == (i == 2)
        sessions = app.state.db.list_recent_sessions()
        assert len({s["caller_id"] for s in sessions if s["caller_id"].startswith("ANON-")}) == 2


def test_rate_limit_under_pressure_preserves_live_buckets():
    limit = SlidingWindowRateLimiter(max_requests=1, window_seconds=60, max_keys=16)
    for i in range(16):
        assert limit.allow(str(i))
    assert not limit.allow("new")
    assert not limit.allow("0")


def test_expired_admissions_stay_spent_after_pruning_and_migration(tmp_path):
    path = str(tmp_path / "phone.db")
    db = MysteryDB(path)
    now = 1_800_000_000
    first, second = "CA" + "7"*32, "CA" + "8"*32

    def grant(sid, timestamp):
        return db.admit_call(sid, "+14155550101", "+14155550102", "inbound", "", hash_token("grant"), timestamp)

    assert grant(first, now) and db.consume_twiml_handshake(first, hash_token("grant"), now+3)
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TABLE admitted_call_digests")
    db = MysteryDB(path)
    assert grant(second, now + 172800)
    assert grant(first, now + 172830) is None
    db = MysteryDB(path)
    assert grant(second, now + 345600) is None
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT count(*) FROM admitted_call_digests WHERE length(digest)=32").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM twiml_handshakes").fetchone()[0] == 0


def test_existing_case_and_event_sids_are_migrated_without_grants(tmp_path):
    path = str(tmp_path / "legacy.db")
    db = MysteryDB(path)
    a, b = "CA" + "3"*32, "CA" + "4"*32
    phone = "+14155550101"
    db.get_or_create_session(phone, a)
    assert db.log_event(phone, b, "legacy", {})
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TABLE admitted_call_digests")
    db = MysteryDB(path)
    for sid in (a, b):
        assert db.admit_call(sid, phone, "+14155550102", "inbound", "", hash_token("grant"), 1800000000) is None


def test_signed_inbound_only_rejects_other_routes_at_webhook_and_setup(tmp_path):
    import time
    from app.security import mint_ws_setup_token
    origin, secret = "https://game.example", "offline-fixture"
    service, player = "+14155550102", "+14155550101"
    signer = RequestValidator(secret)
    cfg = Settings(public_base_url=origin, db_path=str(tmp_path/"test.db"), enable_outbound_calls=False,
                   twilio_auth_token=secret, twilio_account_sid="AC"+"0"*32, require_twilio_signature=True, twilio_phone_number=service)
    app = create_app(cfg, llm_override=object())

    def headers(path, data):
        return {"X-Twilio-Signature": signer.compute_signature(origin + path, data)}

    with TestClient(app) as client:
        sid = "CA" + "8"*32
        for direction in ("", "outbound-dial", "outbound-api", "inbound", "bad"):
            data = {"AccountSid":cfg.twilio_account_sid, "CallSid": sid, "From": service, "To": player, "Direction": direction}
            resp = client.post("/twiml", data=data, headers=headers("/twiml", data))
            assert ET.fromstring(resp.text).find("./Reject") is not None
        db = app.state.db
        now = int(time.time())
        token = mint_ws_setup_token(secret, sid, now + 300)
        assert db.admit_call(sid, service, player, "outbound-api", "", hash_token(token), now, account_sid=cfg.twilio_account_sid)
        with client.websocket_connect("/ws/call", headers=headers("/ws/call", {})) as ws:
            ws.send_json({"type":"setup", "callSid":sid, "direction":"inbound", "customParameters":{"wsToken": token}})
            assert ws.receive_json()["token"] == "Call route not authorized."
        assert db.get_session(player) is None


def test_signed_missing_destination_denied_by_both_stages(tmp_path):
    import time
    from app.security import mint_ws_setup_token

    origin, secret = "https://game.example", "offline-fixture"
    cfg = Settings(public_base_url=origin, db_path=str(tmp_path / "test.db"), require_twilio_signature=True,
                   twilio_auth_token=secret, twilio_account_sid="AC"+"0"*32, twilio_phone_number="+14155550102")
    app = create_app(cfg, llm_override=object())
    signer = RequestValidator(secret)
    def headers(path, data):
        return {"X-Twilio-Signature": signer.compute_signature(origin+path, data)}

    sid, caller = "CA"+"a"*32, "+14155550101"
    with TestClient(app) as client:
        data = {"AccountSid":cfg.twilio_account_sid, "CallSid":sid, "From":caller, "Direction":"inbound", "StirVerstat":"TN-Validation-Passed-A"}
        response = client.post("/twiml", data=data, headers=headers("/twiml", data))
        assert ET.fromstring(response.text).find("./Reject") is not None
        db = app.state.db
        now = int(time.time())
        grant = mint_ws_setup_token(secret, sid, now+300)
        assert db.admit_call(sid, caller, "", "inbound", "TN-Validation-Passed-A", hash_token(grant), now, account_sid=cfg.twilio_account_sid)
        with client.websocket_connect("/ws/call", headers=headers("/ws/call", {})) as ws:
            ws.send_json({"type":"setup", "callSid":sid, "to": cfg.twilio_phone_number, "customParameters":{"wsToken":grant}})
            assert ws.receive_json()["token"] == "Call route not authorized."
        assert not db.list_recent_sessions()



def test_valid_grant_requires_matching_setup_frame(tmp_path):
    import time
    from twilio.request_validator import RequestValidator
    from app.security import mint_ws_setup_token, hash_token

    origin, secret = "https://phone.example.test", "test-auth-token"
    caller, line = "+14155550101", "+14155550102"
    cfg = Settings(public_base_url=origin, db_path=str(tmp_path / "setup.db"), require_twilio_signature=True,
                   twilio_auth_token=secret, twilio_phone_number=line, twilio_account_sid="AC"+"1"*32)
    app = create_app(cfg, llm_override=object())
    signer = RequestValidator(secret)
    headers = {"X-Twilio-Signature":signer.compute_signature(origin+"/ws/call", {})}
    mismatches = [("to", None), ("to", "+14155550103"), ("direction", "outbound-api"),
                  ("direction", None), ("from", None), ("accountSid", None), ("from", "+14155550109"), ("accountSid", "AC"+"2"*32)]
    with TestClient(app) as client:
        db = app.state.db
        for i, (field, bad) in enumerate(mismatches):
            sid = "CA" + str(i)*32
            now = int(time.time())
            grant = mint_ws_setup_token(secret, sid, now+300)
            assert db.admit_call(sid, caller, line, "inbound", "TN-Validation-Passed-A", hash_token(grant), now, cooldown_sec=0, account_sid=cfg.twilio_account_sid)
            frame = {"type":"setup", "callSid":sid, "from":caller, "to":line, "direction":"inbound",
                     "accountSid":cfg.twilio_account_sid, "customParameters":{"wsToken":grant}}
            if bad is None:
                del frame[field]
            else:
                frame[field] = bad
            with client.websocket_connect("/ws/call", headers=headers) as ws:
                ws.send_json(frame)
                assert ws.receive_json()["token"] == "Call route not authorized."
            assert not db.list_recent_sessions()
