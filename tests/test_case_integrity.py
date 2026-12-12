"""Offline regressions for call ownership, evidence, battery and barge-in integrity."""

import asyncio
import json
import sqlite3
from contextlib import closing
from unittest.mock import Mock

import pytest

from app.config import Settings
from app.cr_protocol import SwitchboardCallSession
from app.db import MysteryDB
from app.llm import StreamEvent
from app.story import CHARACTERS, CONTRADICTION_PREREQ_CLUES, LINE_CLUES, LINE_CONTRADICTIONS
from app.tools import MysteryToolExecutor


class Handset:
    def __init__(self):
        self.frames = []
        self.hud = []

    async def send_json(self, frame):
        self.frames.append(frame)

    async def broadcast(self, frame):
        self.hud.append(frame)


class Script:
    def __init__(self, speech="The relay opened before the storm.", *, pause=False):
        self.speech = speech
        self.started = asyncio.Event()
        self.resume = asyncio.Event()
        self.calls = 0
        if not pause:
            self.resume.set()

    async def stream_turn(self, **kwargs):
        self.calls += 1
        self.run_tool = kwargs["tool_runner"]
        yield StreamEvent(kind="text", text=self.speech, ttft_ms=12.34)
        self.started.set()
        await self.resume.wait()
        yield StreamEvent(kind="text", text=" Listen carefully.")
        yield StreamEvent(kind="done", ttft_ms=12.34)


@pytest.fixture
def db(tmp_path):
    return MysteryDB(str(tmp_path / "case.db"))


async def connect(db, llm=None, *, resume=None, simulator=True, **kwargs):
    ws = Handset()
    session = SwitchboardCallSession(
        websocket=ws, db=db, llm=llm or Script(), broadcast_hud=ws.broadcast,
        settings=Settings(db_path=db.db_path, require_twilio_signature=False),
        is_simulator=simulator, **kwargs,
    )
    msg = {"type": "setup", "from": "+15550100000", "callSid": "same-call"}
    if resume:
        msg.update({"from": resume["caller_id"], "caseToken": resume["reset_token"]})
    await session.handle_message(msg)
    assert session.setup_done
    return session


async def prompt(session, *, wait=True):
    await session.handle_message({"type": "prompt", "voicePrompt": "What happened?"})
    if wait:
        await asyncio.wait_for(session.turn_task, 3)


def interrupt(text):
    return {"type": "interrupt", "utteranceUntilInterrupt": text, "durationUntilInterruptMs": 75}


@pytest.mark.parametrize("old_first", [True, False])
@pytest.mark.parametrize("simulator", [True, False], ids=["sim-resume", "same-sid"])
async def test_takeover_fences_inflight_voice_tools_and_writes(db, old_first, simulator):
    script = Script(pause=True)
    old = await connect(db, script, simulator=simulator)
    await prompt(old, wait=False)
    await asyncio.wait_for(script.started.wait(), 2)
    cid = old.caller_id
    before = db.get_session(cid)
    peer = MysteryDB(db.db_path)
    new = await connect(peer, resume=before if simulator else None, simulator=simulator)
    assert new.caller_id == cid and new.writer_epoch != old.writer_epoch
    old.ws.frames.clear()
    old.ws.hud.clear()

    async def finish_old():
        script.resume.set()
        await old.turn_task
        await old.handle_message({"type": "dtmf", "digit": "3"})
        await old.handle_message(interrupt("The relay"))
        assert not (await script.run_tool("reveal_clue", {"clue_id": "C2"}))["ok"]
        assert not (await old.tool_executor.execute("submit_final_verdict", {"accused_line": 2}, cid))["ok"]
        assert not await old._persist_turn_commit(999)
        guard = dict(expected_generation=old.session_generation, expected_writer_epoch=old.writer_epoch)
        assert db.set_active_line(cid, 3, **guard) is None
        assert not db.reveal_clue(cid, "C2", "late", **guard)["ok"]
        assert not db.adjust_stress(cid, 1, 20, **guard)["ok"]
        assert not db.log_event(cid, old.call_sid, "late", {}, **guard)
        assert not db.save_verdict_once(cid, {"solved": False}, **guard)
        assert db.record_interrupt_atomically(
            cid, old.call_sid, 1, 10, [], "", 0,
            expected_history_version=db.get_session(cid)["history_version"], **guard,
        ) is None
        await old.close()
        assert not old.ws.frames and not old.ws.hud

    if old_first:
        await finish_old()
        assert db.get_session(cid)["last_ttft_ms"] is None
    await prompt(new)
    if not old_first:
        await finish_old()
    await new.close()
    state = db.get_session(cid)
    assert state["turn_count"] == 1 and state["remaining_seconds"] == 578
    assert state["last_ttft_ms"] == 12.3 and state["active_line"] == 1
    assert state["verdict"] is None and not state["clues"] and not state["barge_in_count"]
    assert len(state["history"]) == 2 and "Listen carefully" in state["history"][-1]["parts"][0]["text"]


@pytest.mark.parametrize("with_interrupt", [True, False])
async def test_reconcile_adopts_actual_commit_and_rejected_turn_cannot_change_ttft(db, with_interrupt):
    call = await connect(db)
    pair = [{"role": role, "parts": [{"text": text}]} for role, text in [("user", "probe"), ("model", "reply")]]
    saved = db.save_history(
        call.caller_id, pair, tick_seconds=10, ttft_ms=7,
        expected_generation=call.session_generation, expected_history_version=call.history_version,
    )
    assert saved and not await call._persist_turn_commit(888)
    if with_interrupt:
        await call.handle_message(interrupt("Recovered"))
        assert call.history == pair
    await call.close()
    after = db.get_session(call.caller_id)
    assert not call.session_stale and after["history"] == pair
    assert after["remaining_seconds"] == 590 and after["last_ttft_ms"] == 7


@pytest.mark.parametrize("mode", ["last-turn", "dtmf", "resume", "turn-limit"])
async def test_terminal_transition_is_once_and_blocks_input_and_tools(db, mode):
    call = await connect(db)
    cid = call.caller_id
    if mode != "turn-limit":
        db.save_history(cid, [], tick_seconds=580 if mode == "last-turn" else 600)
    if mode == "last-turn":
        await prompt(call)
    elif mode == "dtmf":
        await call.handle_message({"type": "dtmf", "digit": "2"})
    elif mode == "resume":
        call = await connect(db, resume=db.get_session(cid))
    else:
        call.completed_turns = 40
        await call.handle_message({"type": "prompt", "voicePrompt": "again"})
    assert call.ended
    ends = [f for f in call.ws.frames if f["type"] == "end"]
    assert len(ends) == 1
    reason = "turn-limit" if mode == "turn-limit" else "battery-expired"
    assert json.loads(ends[0]["handoffData"])["reasonCode"] == reason
    state = db.get_session(cid)
    if mode == "last-turn":
        assert state["remaining_seconds"] == 0 and state["last_ttft_ms"] == 12.3
        assert state["history"][-1]["role"] == "model"
    frames = call.ws.frames.copy()
    for msg in (interrupt("The"), {"type": "dtmf", "digit": "2"}, {"type": "prompt", "voicePrompt": "again"}):
        await call.handle_message(msg)
    assert not await call.switch_line(3)
    assert not (await call.tool_executor.execute("reveal_clue", {"clue_id": "C2"}, cid))["ok"]
    assert call.ws.frames == frames and db.get_session(cid) == state
    assert call.llm.calls == int(mode == "last-turn")
    await call.close()


@pytest.mark.parametrize("active", [True, False])
async def test_interrupt_only_uses_complete_server_prefix_once(db, active):
    speech = "The  relay opened before the storm and the chart recorded it."
    script = Script(speech, pause=active)
    call = await connect(db, script)
    await prompt(call, wait=not active)
    await asyncio.wait_for(script.started.wait(), 2)
    await call.handle_message(interrupt(speech[:48] + " fabricated words"))
    state = db.get_session(call.caller_id)
    assert "fabricated" not in json.dumps(state["history"])
    assert state["stress"]["1"] == 25
    await call.handle_message(interrupt("THE relay op"))
    assert call.ws.hud[-1]["utteranceUntilInterrupt"] == "The  relay op"
    await call.handle_message(interrupt("The"))
    state = db.get_session(call.caller_id)
    assert state["history"][-1]["parts"][0]["text"] == "The  relay op"
    assert state["stress"]["1"] == 35
    await call.handle_message({"type": "dtmf", "digit": "2"})
    await call.handle_message(interrupt(CHARACTERS[2].greeting[:17]))
    after = db.get_session(call.caller_id)
    assert after["stress"] == state["stress"] and after["history"] == state["history"]
    await call.close()


async def test_interrupt_pressure_belongs_to_speaker(db):
    call = await connect(db)
    await prompt(call)
    db.set_active_line(call.caller_id, 2)
    await call.handle_message(interrupt("The relay"))
    assert db.get_session(call.caller_id)["stress"] == {"1": 35, "2": 35, "3": 15}
    await call.close()


@pytest.mark.parametrize("xid", sorted(CONTRADICTION_PREREQ_CLUES))
async def test_evidence_or_pressure_on_committed_line(db, xid):
    line = next(n for n, ids in LINE_CONTRADICTIONS.items() if xid in ids)
    executor = MysteryToolExecutor(db)
    required = sorted(CONTRADICTION_PREREQ_CLUES[xid])
    for mask in range(1 << len(required)):
        cid = f"evidence-{mask}"
        db.get_or_create_session(cid)
        for i, clue in enumerate(required):
            if mask & (1 << i):
                source = next(n for n, ids in LINE_CLUES.items() if clue in ids)
                db.set_active_line(cid, source)
                found = await executor.execute("reveal_clue", {"clue_id": clue}, cid, active_line=source)
                assert found["ok"]
        db.set_active_line(cid, line)
        result = await executor.execute("log_contradiction", {"contradiction_id": xid}, cid, active_line=line)
        assert result["ok"] == (mask == (1 << len(required)) - 1)

    for pressure in (54, 55):
        cid = f"pressure-{pressure}"
        db.set_active_line(cid, line)
        db.adjust_stress(cid, line, pressure - CHARACTERS[line].default_stress)
        result = await executor.execute("log_contradiction", {"contradiction_id": xid}, cid, active_line=line)
        assert result["ok"] == (pressure >= 55)


async def test_transaction_rechecks_line_and_pressure_at_write(db, monkeypatch):
    peer = MysteryDB(db.db_path)
    executor = MysteryToolExecutor(db)
    cid = "changing"
    db.set_active_line(cid, 2)
    db.adjust_stress(cid, 2, 20)
    original = db.log_contradiction

    def pressure_changed(*args, **kwargs):
        peer.adjust_stress(cid, 2, -1)
        return original(*args, **kwargs)

    monkeypatch.setattr(db, "log_contradiction", pressure_changed)
    assert not (await executor.execute("log_contradiction", {"contradiction_id": "X1"}, cid, active_line=2))["ok"]
    reveal = db.reveal_clue

    def line_changed(*args, **kwargs):
        peer.set_active_line(cid, 1)
        return reveal(*args, **kwargs)

    monkeypatch.setattr(db, "reveal_clue", line_changed)
    assert not (await executor.execute("reveal_clue", {"clue_id": "C3"}, cid, active_line=2))["ok"]
    peer.adjust_stress(cid, 2, 10)
    assert not (await executor.execute("log_contradiction", {"contradiction_id": "X1"}, cid, active_line=2))["ok"]
    state = db.get_session(cid)
    assert not state["clues"] and not state["contradictions"] and state["active_line"] == 1


def test_interrupt_only_retention_and_atomic_state(db):
    sess = db.create_unique_sim_session("test")
    cid = sess["caller_id"]
    # Keep a reader open so SQLite need not tear down the WAL on each write.
    with closing(sqlite3.connect(db.db_path)) as conn:
        conn.execute("SELECT COUNT(*) FROM session_events").fetchone()
        for i in range(2003):
            result = db.record_interrupt_atomically(
                cid, "test", 1, 1, [{"role": "model", "parts": [{"text": str(i)}]}], str(i), i,
                expected_generation=1, expected_history_version=i, expected_writer_epoch=sess["writer_epoch"],
            )
            assert result is not None
        count, first, last = conn.execute("SELECT COUNT(*), MIN(id), MAX(id) FROM session_events").fetchone()
        assert (count, first, last) == (2000, 4, 2003)
    state = db.get_session(cid)
    assert state["barge_in_count"] == state["history_version"] == 2003
    assert state["stress"]["1"] == 100 and state["history"][0]["parts"][0]["text"] == "2002"


async def test_deltas_and_interims_do_not_read_session_and_reset_fences_output(db, monkeypatch):
    received = []

    async def ephemeral(cid, payload, generation):
        received.append(payload)

    class Deltas:
        async def stream_turn(self, **kwargs):
            reads.reset_mock()
            for _ in range(12):
                yield StreamEvent(kind="text", text="chunk ")
                await call.handle_message({"type": "prompt", "voicePrompt": "partial", "last": False})
            count.append(reads.call_count)
            MysteryDB(db.db_path).reset_session(call.caller_id)
            yield StreamEvent(kind="text", text="stale")
            yield StreamEvent(kind="done")

    count = []
    call = await connect(db, Deltas(), broadcast_ephemeral=ephemeral)
    reads = Mock(wraps=db.get_session)
    monkeypatch.setattr(db, "get_session", reads)
    await prompt(call)
    assert count == [0] and len(received) == 24
    assert "stale" not in json.dumps(received + call.ws.frames)
    await call.close()


@pytest.mark.parametrize("destination", ["hud", "handset"])
async def test_takeover_cancels_already_blocked_output(db, destination):
    blocked = asyncio.Event()
    release = asyncio.Event()
    late = []

    async def delayed(*args):
        blocked.set()
        await release.wait()
        late.append(args)

    old = await connect(db)
    if destination == "hud":
        old.broadcast_ephemeral = delayed
    else:
        old.ws.send_json = delayed
    await prompt(old, wait=False)
    await asyncio.wait_for(blocked.wait(), 2)
    new = await connect(MysteryDB(db.db_path), resume=db.get_session(old.caller_id))
    release.set()
    await asyncio.wait_for(old.turn_task, 2)
    assert not late
    assert db.get_session(new.caller_id)["turn_count"] == 0
    await old.close()
    await new.close()
