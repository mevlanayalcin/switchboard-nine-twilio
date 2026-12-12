"""Offline authentication budget and public URL regressions."""

from unittest.mock import Mock

import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient

from app import main
from app.config import Settings
from app.security import SlidingWindowRateLimiter


@pytest.mark.parametrize("signed,outbound", [(True, False), (False, True)])
@pytest.mark.parametrize("base", ["", " ", "http://demo.test", "https://demo.test/path", "https://user@example.test"])
def test_twilio_requires_explicit_https_origin(tmp_path, signed, outbound, base):
    cfg = Settings(_env_file=None, db_path=str(tmp_path / "db"), public_base_url=base,
                   require_twilio_signature=signed, enable_outbound_calls=outbound)
    with pytest.raises(ValueError, match="PUBLIC_BASE_URL"), TestClient(main.create_app(cfg)):
        pass
    assert not (tmp_path / "db").exists()


def test_unsigned_local_simulation_has_no_public_default(tmp_path, monkeypatch):
    monkeypatch.delenv("PUBLIC_BASE_URL", raising=False)
    cfg = Settings(_env_file=None, db_path=str(tmp_path / "db"), require_twilio_signature=False,
                   enable_outbound_calls=False, allow_local_sim_origins=True)
    with TestClient(main.create_app(cfg, llm_override=object())) as client:
        assert cfg.public_base_url == cfg.ws_url == ""
        with client.websocket_connect("/ws/sim", headers={"Origin": "http://127.0.0.1:3121"}):
            pass


@pytest.fixture
def client(tmp_path):
    cfg = Settings(_env_file=None, db_path=str(tmp_path / "db"), public_base_url="https://demo.test",
                   twilio_account_sid="AC"+"0"*32, twilio_auth_token="test-auth-token", twilio_phone_number="+14155550102",
                   enable_outbound_calls=True, outbound_operator_token="offline-" + "operator-fixture-1234")
    with TestClient(main.create_app(cfg, llm_override=object())) as c:
        yield c


def test_operator_lockout_precedes_comparison_across_routes(client, monkeypatch):
    state = client.app.state
    row = state.db.create_unique_sim_session()
    path = "/api/case/" + row["caller_id"]
    good = {"X-Operator-Token": state.settings.outbound_operator_token}
    bad = {"X-Operator-Token": "wrong", "X-Case-Token": row["reset_token"]}
    state.op_auth_limiter.max_requests = 3
    assert client.get(path, headers=bad).status_code == 403
    for _ in range(6):
        assert client.get(path, headers=good).status_code == 200
    assert client.post("/api/outbound-call", headers=bad).status_code == 403
    with client.websocket_connect("/ws/hud?caller=other", headers=bad) as ws:
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()

    compare = Mock(wraps=main.constant_time_equal)
    monkeypatch.setattr(main, "constant_time_equal", compare)
    for headers in (good, bad):
        assert client.get(path, headers=headers).status_code == 429
        assert client.post(path + "/reset", headers=headers).status_code == 429
        assert client.post("/api/outbound-call", headers=headers).status_code == 429
        with client.websocket_connect("/ws/hud/private?caller=other", headers=headers) as ws:
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_json()
            assert closed.value.code == 4429
    compare.assert_not_called()
    assert client.get(path, headers={"X-Case-Token": row["reset_token"]}).status_code == 200
    with client.websocket_connect("/ws/hud") as ws:
        assert ws.receive_json()["session"]["caller_id"] == "***"


def test_case_lockout_precedes_read_and_reset_and_is_scoped(client, monkeypatch):
    state = client.app.state
    row, other = state.db.create_unique_sim_session(), state.db.create_unique_sim_session()
    path = "/api/case/" + row["caller_id"]
    good = {"X-Case-Token": row["reset_token"]}
    bad = {"X-Case-Token": "invalid"}
    state.case_auth_limiter.max_requests = 2
    assert client.post(path + "/reset", headers=bad).status_code == 403
    for _ in range(5):
        assert client.get(path, headers=good).status_code == 200
    with client.websocket_connect("/ws/hud/private") as ws:
        ws.send_json({"type": "auth", "callerId": row["caller_id"], "caseToken": "invalid"})
        with pytest.raises(WebSocketDisconnect):
            ws.receive_json()
    with monkeypatch.context() as m:
        read, reset = Mock(), Mock()
        m.setattr(main, "_read_case", read)
        m.setattr(state.db, "authorize_and_reset_session", reset)
        assert client.get(path, headers=good).status_code == 429
        assert client.post(path + "/reset", headers=good).status_code == 429
        with client.websocket_connect("/ws/hud?caller=" + row["caller_id"], headers=good) as ws:
            with pytest.raises(WebSocketDisconnect):
                ws.receive_json()
        read.assert_not_called()
        reset.assert_not_called()
    assert client.get("/api/case/" + other["caller_id"],
                      headers={"X-Case-Token": other["reset_token"]}).status_code == 200
    assert client.get(path, headers={"X-Operator-Token": state.settings.outbound_operator_token}).status_code == 200


def test_inflight_reservations_and_expiry(monkeypatch):
    clock = Mock()
    monkeypatch.setattr("app.security.time", clock)
    clock.monotonic.side_effect = [1, 2, 3, 4, 5, 12]
    limit = SlidingWindowRateLimiter(max_requests=2, window_seconds=10)
    assert limit.allow("peer")
    stamp = limit.reserve("peer")
    assert stamp is not None and not limit.allow("peer")
    limit.refund("peer", stamp)
    assert limit.allow("peer")
    assert not limit.allow("peer")
    assert limit.allow("peer")


def test_rotating_callers_share_peer_budget_and_throttle_keeps_case(client, monkeypatch):
    state = client.app.state
    state.case_ip_limiter.max_requests = 3
    row = state.db.create_unique_sim_session()
    path = "/api/case/" + row["caller_id"]
    good = {"X-Case-Token": row["reset_token"]}
    for i in range(3):
        assert client.get(path, headers=good).status_code == 200
        assert client.get(f"/api/case/SIM-OTHER-{i}", headers={"X-Case-Token": "wrong"}).status_code == 403
    assert client.get(path, headers=good).status_code == 429
    assert len(state.case_auth_limiter._hits) == 3
    with client.websocket_connect("/ws/hud/private") as ws:
        ws.send_json({"type": "auth", "callerId": row["caller_id"], "caseToken": row["reset_token"]})
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 4429
    monkeypatch.setattr(main, "extract_client_ip", lambda *args: "192.0.2.72")
    assert client.get(path, headers=good).status_code == 200


def test_wire_preserves_spoken_text_and_throttle_retains_token():
    from pathlib import Path
    import json
    import subprocess

    page = (Path(__file__).parents[1] / "static/index.html").read_text()
    redact = page[page.index("function redactWirePayload"):page.index("function logWire")]
    code = redact + """
const val = redactWirePayload({type:"text",token:"rain",caseToken:"secret",nested:{token:"secret"}});
console.log(JSON.stringify(val));
"""
    assert json.loads(subprocess.check_output(["node", "-e", code], text=True)) == {
        "type": "text", "token": "rain", "caseToken": "[REDACTED]", "nested": {"token": "[REDACTED]"}}
    throttle = page.split("ev.code === 4429", 1)[1].split("ev.code === 4403", 1)[0]
    assert "return;" in throttle and "disconnectHandset" not in throttle and "currentCaseToken" not in throttle
    assert "scoped && m.utteranceUntilInterrupt" in page


def test_offline_settings_ignore_dotenv_and_credentials(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("VERTEX_ADC_PRIMARY=ignored\nENABLE_OUTBOUND_CALLS=true\n")
    settings = Settings()
    assert not settings.enable_outbound_calls and not settings.vertex_adc_primary and not settings.twilio_auth_token


def test_wire_includes_intermediate_speech_and_masks_credentials():
    from pathlib import Path
    import json
    import subprocess

    page = (Path(__file__).parents[1] / "static/index.html").read_text()
    handler = page.split("socket.onmessage = (ev) => {", 1)[1].split('if (m.type === "end")', 1)[0]
    redact = page[page.index("function redactWirePayload"):page.index("function logWire")]
    code = redact + """
const log = [], socket = {}, callWs = socket;
let replyBuf = 'already speaking';
function logWire(direction, payload) {log.push(redactWirePayload(payload));}
function receive(ev) {""" + handler + """}
for (const token of ['A', 'B', 'C']) {
  receive({data:JSON.stringify({type:'text', token, last:token==='C', caseToken:'private'})});
}
console.log(JSON.stringify(log));
"""
    frames = json.loads(subprocess.check_output(["node", "-e", code], text=True))
    assert [f["token"] for f in frames] == ["A", "B", "C"]
    assert all(f["caseToken"] == "[REDACTED]" for f in frames)
