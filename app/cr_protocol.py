"""Twilio ConversationRelay WebSocket session controller for Switchboard Nine."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import math
import re
import secrets
import threading
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Protocol

from fastapi import WebSocket

from app.config import Settings
from app.db import MysteryDB, normalize_caller_id
from app.security import (
    hash_token,
    mask_call_sid,
    mask_phone,
    validate_call_sid,
    validate_e164,
    verify_ws_setup_token,
)
from app.story import CHARACTERS, CONTRADICTIONS, character_clue_catalog
from app.tools import TOOL_DECLARATIONS, MysteryToolExecutor, sanitize_tool_hud_result

_ANON_VALUES = frozenset({"", "anonymous", "private", "restricted", "unknown", "unavailable"})


def _normalize_live_caller(raw_phone: str, call_sid: str) -> str:
    """Assign isolated call-scoped identities to anonymous, withheld, or non-E.164 callers."""
    cleaned = (raw_phone or "").strip()
    if cleaned.lower() in _ANON_VALUES or not validate_e164(cleaned):
        suffix = hashlib.sha256(call_sid.encode()).hexdigest() if call_sid else secrets.token_hex(32)
        return f"ANON-{suffix}"
    return normalize_caller_id(cleaned)

logger = logging.getLogger(__name__)


def _is_utf8_encodable(val: str) -> bool:
    try:
        val.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _safe_scalar_str(val: Any, max_len: int = 160) -> str:
    """Convert scalar values to UTF-8-safe bounded strings without stringifying container objects."""
    if isinstance(val, bool) or isinstance(val, (str, int)):
        out = str(val)[:max_len]
        return out if _is_utf8_encodable(out) else ""
    if isinstance(val, float) and math.isfinite(val):
        return str(val)[:max_len]
    return ""


def _verified_prefix(spoken: str, reported: Any) -> str:
    """Match the complete report, preserving only characters the server sent."""
    if not isinstance(reported, str) or len(reported) > 4000:
        return ""
    words = reported.split()
    if not words:
        return ""
    tokens = re.finditer(r"\S+", spoken)
    for i, word in enumerate(words):
        token = next(tokens, None)
        if token is None:
            return ""
        end = token.start() + len(word)
        if end > token.end() or (i < len(words) - 1 and end != token.end()):
            return ""
        if spoken[token.start():end].casefold() != word.casefold():
            return ""
    return spoken[:end]


def _safe_int(val: Any, default: int = 0, lo: int = 0, hi: int = 600_000) -> int:
    """Parse finite integers safely with bounds clamping, catching OverflowError and non-finite inputs."""
    if isinstance(val, bool) or val is None:
        return default
    if isinstance(val, float) and not math.isfinite(val):
        return default
    try:
        parsed = int(val)
    except (ValueError, TypeError, OverflowError):
        return default
    return max(lo, min(hi, parsed))


_HUD_EVENT_SCHEMAS: dict[str, dict[str, str]] = {
    "call_setup": {"resumedCallback": "bool", "direction": "str:32", "callType": "str:32"},
    "caller_interim": {"text": "str:1000", "turnState": "str:32"},
    "caller_final": {"text": "str:1000", "turnState": "str:32"},
    "board_updated": {"tool": "str:64", "result": "tool_result"},
    "tool_call": {"tool": "str:64", "result": "tool_result"},
    "agent_token": {"token": "str:1000", "ttftMs": "opt_float"},
    "agent_done": {"fullText": "str:4000", "character": "str:64", "ttftMs": "opt_float"},
    "voice_switched": {"line": "int", "character": "str:64", "voice": "str:64"},
    "barge_in": {"utteranceUntilInterrupt": "str:240", "durationUntilInterruptMs": "int", "newStress": "int"},
    "dtmf": {"digit": "str:8"},
    "cr_info": {"payload": "cr_payload"},
    "cr_error": {"payload": "cr_payload"},
    "call_disconnected": {},
}


def _coerce_hud_field(spec: str, val: Any, *, tool_name: str = "") -> Any:
    """Enforce strict per-event field type and nested-key allowlist before emitting HUD events."""
    if spec.startswith("str:"):
        max_len = int(spec.split(":", 1)[1])
        if isinstance(val, str) and _is_utf8_encodable(val):
            return val[:max_len]
        return ""
    if spec == "opt_float":
        return _safe_optional_float(val)
    if spec == "int":
        return _safe_int(val, 0, 0, 600_000)
    if spec == "bool":
        return val if isinstance(val, bool) else False
    if spec == "tool_result":
        return sanitize_tool_hud_result(tool_name, val) if isinstance(val, dict) else {}
    if spec == "cr_payload":
        return _sanitize_cr_event_payload(val) if isinstance(val, dict) else {"type": "", "code": "", "description": ""}
    return None


def _sanitize_cr_event_payload(msg: dict[str, Any]) -> dict[str, str]:
    """Allowlist only safe scalar ConversationRelay diagnostic fields for logs and HUD."""
    return {
        "type": _safe_scalar_str(msg.get("type"), 32),
        "code": _safe_scalar_str(msg.get("code"), 64),
        "description": _safe_scalar_str(msg.get("description"), 160),
    }


def _safe_optional_float(val: Any) -> float | None:
    """Convert numeric values safely to finite float or None, catching OverflowError/containers."""
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    try:
        fval = float(val)
    except (OverflowError, ValueError, TypeError):
        return None
    return round(fval, 1) if math.isfinite(fval) else None


def redact_session_for_hud(sess: dict[str, Any]) -> dict[str, Any]:
    """Return a strictly allowlisted copy of a mystery session without tokens, notes, or unknown nested keys."""
    raw_clues = sess.get("clues") if isinstance(sess.get("clues"), list) else []
    safe_clues = [
        {"clue_id": _safe_scalar_str(c.get("clue_id"), 16), "found_at": _safe_scalar_str(c.get("found_at"), 32)}
        for c in raw_clues
        if isinstance(c, dict) and _safe_scalar_str(c.get("clue_id"), 16)
    ]
    raw_contras = sess.get("contradictions") if isinstance(sess.get("contradictions"), list) else []
    safe_contras = [
        {
            "contradiction_id": _safe_scalar_str(x.get("contradiction_id"), 16),
            "summary": CONTRADICTIONS.get(_safe_scalar_str(x.get("contradiction_id"), 16), {}).get("summary", ""),
            "found_at": _safe_scalar_str(x.get("found_at"), 32),
        }
        for x in raw_contras
        if isinstance(x, dict) and _safe_scalar_str(x.get("contradiction_id"), 16)
    ]
    raw_stress = sess.get("stress") if isinstance(sess.get("stress"), dict) else {}
    safe_stress = {
        str(k): max(0, min(100, _safe_int(raw_stress.get(str(k)), CHARACTERS[k].default_stress, 0, 100)))
        for k in CHARACTERS
    }
    raw_verdict = sess.get("verdict")
    safe_verdict: dict[str, Any] | None = None
    if isinstance(raw_verdict, dict):
        safe_verdict = {
            "solved": bool(raw_verdict.get("solved", False)),
            "grade": _safe_scalar_str(raw_verdict.get("grade"), 40),
            "accused_line": _safe_int(raw_verdict.get("accused_line"), 0, 0, 9),
            "true_saboteur": _safe_scalar_str(raw_verdict.get("true_saboteur"), 64),
            "clues_found": _safe_int(raw_verdict.get("clues_found"), 0, 0, 20),
            "contradictions_found": _safe_int(raw_verdict.get("contradictions_found"), 0, 0, 20),
            "narrative": _safe_scalar_str(raw_verdict.get("narrative"), 320),
        }
    return {
        "caller_id": mask_phone(sess.get("caller_id")),
        "active_line": _safe_int(sess.get("active_line"), 1, 1, 3),
        "remaining_seconds": _safe_int(sess.get("remaining_seconds"), 600, 0, 3600),
        "clues": safe_clues,
        "contradictions": safe_contras,
        "stress": safe_stress,
        "verdict": safe_verdict,
        "turn_count": _safe_int(sess.get("turn_count"), 0, 0, 10000),
        "barge_in_count": _safe_int(sess.get("barge_in_count"), 0, 0, 10000),
        "last_ttft_ms": _safe_optional_float(sess.get("last_ttft_ms")),
        "updated_at": _safe_scalar_str(sess.get("updated_at"), 32),
    }


class StreamingLLM(Protocol):
    def stream_turn(
        self,
        *,
        system_prompt: str | Callable[[], str],
        contents: list[dict[str, Any]],
        tool_declarations: list[dict[str, Any]],
        tool_runner: Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]],
        max_tool_rounds: int = 3,
    ): ...


class _OutputFence(threading.Event):
    """Cancel pending websocket and HUD sends when SQLite revokes the writer."""

    def __init__(self) -> None:
        super().__init__()
        self.pending: set[asyncio.Task[None]] = set()
        self.loop: asyncio.AbstractEventLoop | None = None

    def set(self) -> None:
        super().set()
        # Ownership changes run in SQLite worker threads.
        if self.loop is not None:
            with contextlib.suppress(RuntimeError):  # loop already closed
                self.loop.call_soon_threadsafe(self._cancel_pending)

    def _cancel_pending(self) -> None:
        for task in self.pending:
            task.cancel()

    async def deliver(self, send: Callable[..., Awaitable[None]], *args: Any) -> None:
        if self.is_set():
            return
        self.loop = asyncio.get_running_loop()

        async def guarded_send() -> None:
            if not self.is_set():
                await send(*args)

        task = asyncio.create_task(guarded_send())
        self.pending.add(task)
        try:
            await task
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if not self.is_set() or (current is not None and current.cancelling()):
                raise
        finally:
            self.pending.discard(task)


class SwitchboardCallSession:
    """Manages one ConversationRelay noir switchboard interrogation call."""

    def __init__(
        self,
        *,
        websocket: WebSocket,
        db: MysteryDB,
        settings: Settings,
        llm: StreamingLLM,
        broadcast_hud: Callable[[dict[str, Any]], Awaitable[None]],
        is_simulator: bool = False,
        broadcast_for_session: Callable[..., Awaitable[bool]] | None = None,
        broadcast_ephemeral: Callable[[str, dict[str, Any], int], Awaitable[None]] | None = None,
    ) -> None:
        self.ws = websocket
        self.db = db
        self.settings = settings
        self.llm = llm
        self.broadcast_hud = broadcast_hud
        self.broadcast_for_session = broadcast_for_session
        self.broadcast_ephemeral = broadcast_ephemeral
        self.is_simulator = is_simulator

        self.setup_done = False
        self.call_sid = "SB-UNINIT"
        self.session_id = ""
        self.caller_id = "CALLER-DEFAULT"
        self.session_generation = 1
        self.history_version = 0
        self.session_stale = False
        self.writer_epoch = 0
        self._revoked = _OutputFence()
        self.ended = False
        self._closed = False
        self.active_line = 1
        self.history: list[dict[str, Any]] = []
        self.turn_task: asyncio.Task[None] | None = None
        self._commit_task: asyncio.Task[bool] | None = None
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self.current_spoken_chunks: list[str] = []
        self.turn_seq = 0
        self.completed_turns = 0
        self._active_model_turn_idx: int | None = None
        self._last_model_turn_idx: int | None = None
        self._last_model_text: str = ""
        self._speaker_line: int | None = None
        self._speech_offset = 0
        self._non_history_utterance_active = False
        self._barge_in_applied_turn: int | None = None

        self.tool_executor = MysteryToolExecutor(
            db=db,
            on_switch_line=self.switch_line,
            on_state_change=lambda info: self._emit_hud("board_updated", info),
            can_execute=self._can_play,
        )

    def _owns_writer(self) -> bool:
        if self._revoked.is_set():
            self.session_stale = True
        return not self.session_stale and not self._closed

    def _can_play(self) -> bool:
        return self.setup_done and not self.ended and self._owns_writer()

    @staticmethod
    def _exhausted(sess: dict[str, Any]) -> bool:
        return sess["remaining_seconds"] <= 0 and sess["verdict"] is None

    async def _end_call(self, reason: str = "battery-expired") -> None:
        if self.ended or not self._owns_writer():
            return
        self.ended = True
        message = (
            "Backup batteries depleted. The Sector 9 switchboard has gone dark."
            if reason == "battery-expired" else
            "Switchboard battery exhausted for this call session. Hang up to call back or reset case."
        )
        await self._send_ws_safe({"type": "text", "token": message, "last": True})
        await self._send_ws_safe({"type": "end", "handoffData": json.dumps({"reasonCode": reason})})
        # A simulator can ignore the handoff. Close its transport as well so
        # the receive loop cannot issue a second end on its next idle timeout.
        if self.is_simulator and hasattr(self.ws, "close"):
            with contextlib.suppress(RuntimeError, OSError):
                await self.ws.close(code=1000)

    def _spawn_bg(self, coro: Awaitable[Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)

        def _done(t: asyncio.Task[Any]) -> None:
            self._bg_tasks.discard(t)
            if not t.cancelled():
                _ = t.exception()

        task.add_done_callback(_done)
        return task

    async def _get_fresh_session(self) -> dict[str, Any] | None:
        if not self._owns_writer():
            return None
        sess = await asyncio.to_thread(self.db.get_session, self.caller_id)
        if (
            sess is None or not self._owns_writer()
            or sess["session_generation"] != self.session_generation
            or sess["writer_epoch"] != self.writer_epoch
        ):
            self.session_stale = True
            return None
        self.active_line = int(sess["active_line"])
        return sess

    async def _load_state(self) -> dict[str, Any] | None:
        return await self._get_fresh_session()

    async def _build_system_prompt(self) -> str:
        sess = await self._load_state()
        if sess is None:
            return "You are a telephone operator informing the caller that this case session was reset and they must reconnect."
        char = CHARACTERS[self.active_line]
        stress_val = sess["stress"].get(str(self.active_line), char.default_stress)
        found_clues = [c["clue_id"] for c in sess["clues"]]
        found_contras = [x["contradiction_id"] for x in sess["contradictions"]]
        clue_catalog, contra_catalog = character_clue_catalog(self.active_line)
        return (
            f"You are roleplaying {char.name}, {char.role}, on Extension Line {char.line} of Sector 9 "
            f"during the November 14, 1989 midnight blackout.\n"
            f"Blackout backup batteries remaining: {sess['remaining_seconds']} seconds.\n"
            f"Your current stress meter: {stress_val}/100.\n"
            f"Already discovered clues by this investigator: {found_clues or 'none'}.\n"
            f"Already proven contradictions: {found_contras or 'none'}.\n"
            f"PERSONA & SECRETS:\n{char.alibi_and_secrets}\n"
            f"ALLOWED CLUES ON YOUR LINE (reveal_clue(clue_id, discovery_note) WHEN STATED):\n{clue_catalog}\n"
            f"ALLOWED CONTRADICTIONS ON YOUR LINE (log_contradiction(contradiction_id, summary) WHEN CONFRONTED):\n{contra_catalog}\n"
            f"RULES FOR SPOKEN VOICE:\n"
            f"- Speak ONLY in character as {char.name}, in 2 to 3 crisp noir-era spoken sentences (no stage directions, no markdown, no asterisks).\n"
            f"- If caller asks to switch to Mara (Line 1), Hal (Line 2), or June (Line 3), call switch_extension(target_line).\n"
            f"- Whenever you reveal or confirm a canonical fact listed for your line above, call reveal_clue.\n"
            f"- Whenever caller presses you hard on an alibi gap, call adjust_suspect_stress and log_contradiction if it matches an allowed contradiction for your line.\n"
            f"- If caller explicitly gives a final lockout accusation naming who caused the blackout (Mara/line 1, Hal/line 2, or June/line 3), call submit_final_verdict."
        )

    async def _send_ws(self, payload: dict[str, Any]) -> None:
        if self._owns_writer() and not self.ended:
            await self._revoked.deliver(self.ws.send_json, payload)

    async def _send_ws_safe(self, payload: dict[str, Any]) -> None:
        try:
            if self._owns_writer():
                await self._revoked.deliver(self.ws.send_json, payload)
        except Exception:
            pass

    async def _emit_hud(self, event_type: str, data: dict[str, Any]) -> None:
        await self._revoked.deliver(self._deliver_hud, event_type, data)

    async def _deliver_hud(self, event_type: str, data: dict[str, Any]) -> None:
        if not self._owns_writer():
            return
        schema = _HUD_EVENT_SCHEMAS.get(event_type)
        if schema is None:
            return
        raw_tool = data.get("tool")
        tool_name = raw_tool if isinstance(raw_tool, str) and _is_utf8_encodable(raw_tool) else ""
        event_payload: dict[str, Any] = {
            "type": event_type,
            "callSid": mask_call_sid(self.call_sid),
            "callerId": mask_phone(self.caller_id),
            "activeLine": self.active_line,
            "sessionGeneration": self.session_generation,
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        }
        for key, spec in schema.items():
            if key in data:
                event_payload[key] = _coerce_hud_field(spec, data[key], tool_name=tool_name)
        if event_type in ("agent_token", "caller_interim"):
            if self.broadcast_ephemeral is not None:
                await self.broadcast_ephemeral(self.caller_id, event_payload, self.session_generation)
                return
            if self.broadcast_for_session is None:
                await self.broadcast_hud(event_payload)
                return
        if self.broadcast_for_session is not None:
            delivered = await self.broadcast_for_session(
                event_payload,
                db=self.db,
                caller_id=self.caller_id,
                expected_generation=self.session_generation,
            )
            if not delivered:
                self.session_stale = True
            return
        sess = await asyncio.to_thread(self.db.get_session, self.caller_id)
        if (
            sess is None or not self._owns_writer()
            or sess["session_generation"] != self.session_generation
            or sess["writer_epoch"] != self.writer_epoch
        ):
            self.session_stale = True
            return
        event_payload["session"] = redact_session_for_hud(sess)
        await self.broadcast_hud(event_payload)

    async def handle_message(self, msg: dict[str, Any]) -> None:
        if self.ended or not isinstance(msg, dict):
            return
        mtype = msg.get("type", "")
        if mtype == "setup":
            if self.setup_done:
                return
            await self._on_setup(msg)
            return
        if not self.setup_done:
            await self._send_ws({"type": "text", "token": "Call setup required first.", "last": True})
            return
        if not self._can_play():
            # A reset may warrant a generic reconnect notice, never a case payload.
            if mtype in ("prompt", "dtmf"):
                current = await asyncio.to_thread(self.db.get_session, self.caller_id)
                if current is None or current["session_generation"] != self.session_generation:
                    await self.ws.send_json({"type": "text", "token": "Case was reset. Reconnect to continue.", "last": True})
            return
        if mtype == "prompt":
            await self._on_prompt(msg)
        elif mtype == "interrupt":
            await self._on_interrupt(msg)
        elif mtype == "dtmf":
            await self._on_dtmf(msg)
        elif mtype in ("info", "error"):
            safe_payload = _sanitize_cr_event_payload(msg)
            logged = await asyncio.to_thread(
                self.db.log_event,
                self.caller_id,
                self.call_sid,
                mtype,
                safe_payload,
                expected_generation=self.session_generation,
                expected_writer_epoch=self.writer_epoch,
            )
            if not logged:
                self.session_stale = True
                return
            await self._emit_hud(f"cr_{mtype}", {"payload": safe_payload})

    async def _on_setup(self, msg: dict[str, Any]) -> None:
        candidate_session = _safe_scalar_str(msg.get("sessionId"), 64) or f"VX-{secrets.token_hex(4).upper()}"
        direction = "inbound" if self.is_simulator else (_safe_scalar_str(msg.get("direction"), 32) or "inbound").lower()

        if self.is_simulator:
            candidate_sid = f"SIM-{secrets.token_hex(6).upper()}"
            requested_id = re.sub(r"[^A-Za-z0-9_-]", "", _safe_scalar_str(msg.get("from"), 64).strip())
            provided_token = _safe_scalar_str(msg.get("caseToken"), 128).strip()
            sess = None
            try:
                if requested_id.startswith("SIM-"):
                    sess = await asyncio.to_thread(
                        self.db.authorize_and_resume_sim_session,
                        requested_id,
                        provided_token,
                        candidate_sid,
                    )
                if sess is None:
                    sess = await asyncio.to_thread(self.db.create_unique_sim_session, candidate_sid)
            except Exception as exc:
                logger.warning("Simulator session setup failed: %s", exc)
                await self._send_ws_safe({"type": "text", "token": "Unable to initialize case session.", "last": True})
                return
        else:
            raw_sid = _safe_scalar_str(msg.get("callSid"), 64).strip()
            if self.settings.require_twilio_signature:
                if not validate_call_sid(raw_sid):
                    await self._send_ws_safe({"type": "text", "token": "Invalid call session identifier.", "last": True})
                    return
                custom_params = msg.get("customParameters")
                ws_token = _safe_scalar_str(custom_params.get("wsToken"), 256).strip() if isinstance(custom_params, dict) else ""
                if not verify_ws_setup_token(self.settings.twilio_auth_token, raw_sid, ws_token):
                    await self._send_ws_safe({"type": "text", "token": "Invalid session setup token.", "last": True})
                    return
                handshake = await asyncio.to_thread(
                    self.db.consume_twiml_handshake, raw_sid, hash_token(ws_token), int(time.time())
                )
                if handshake is None:
                    await self._send_ws_safe({"type": "text", "token": "Expired or replayed call setup token.", "last": True})
                    return
                # A valid one-use token alone cannot authorize a different setup frame.
                if (
                    msg.get("to") != handshake["to_phone"]
                    or msg.get("direction") != handshake["direction"]
                    or not handshake["from_phone"]
                    or msg.get("from") != handshake["from_phone"]
                    or msg.get("callSid") != handshake["call_sid"]
                    or not self.settings.twilio_account_sid
                    or msg.get("accountSid") != self.settings.twilio_account_sid
                    or handshake["account_sid"] != self.settings.twilio_account_sid
                ):
                    await self._send_ws_safe({"type": "text", "token": "Call route not authorized.", "last": True})
                    return
                candidate_sid = handshake["call_sid"]
                direction = handshake["direction"]
                participant = None
                if direction == "inbound":
                    number = self.settings.twilio_phone_number
                    if validate_e164(number) and handshake["to_phone"] == number:
                        verified = handshake["stir_verstat"] == "TN-Validation-Passed-A"
                        participant = _normalize_live_caller(handshake["from_phone"] if verified else "", candidate_sid)
                elif direction == "outbound-api" and self.settings.enable_outbound_calls:
                    target = await asyncio.to_thread(self.db.resolve_outbound_target, candidate_sid)
                    if target and target == handshake["to_phone"] and handshake["from_phone"] == self.settings.twilio_phone_number:
                        participant = target
                if not participant:
                    await self._send_ws_safe({"type": "text", "token": "Call route not authorized.", "last": True})
                    return
                cid = normalize_caller_id(participant)
            else:
                candidate_sid = raw_sid or f"SB-{secrets.token_hex(8).upper()}"
                participant = await asyncio.to_thread(self.db.resolve_outbound_target, candidate_sid)
                if not participant:
                    if "outbound" in direction and msg.get("to"):
                        participant = _safe_scalar_str(msg.get("to"), 32)
                    else:
                        participant = _normalize_live_caller(_safe_scalar_str(msg.get("from"), 32), candidate_sid)
                cid = normalize_caller_id(participant)
            try:
                sess = await asyncio.to_thread(self.db.get_or_create_session, cid, candidate_sid)
            except Exception as exc:
                logger.warning("PSTN session setup failed: %s", exc)
                await self._send_ws_safe({"type": "text", "token": "Unable to initialize case session.", "last": True})
                return

        gen = int(sess["session_generation"])
        self.writer_epoch = sess["writer_epoch"]
        await asyncio.to_thread(
            self.db.watch_writer, sess["caller_id"], gen, self.writer_epoch, self._revoked
        )
        if not self._owns_writer():
            return
        self.tool_executor.writer_epoch = self.writer_epoch
        logged = await asyncio.to_thread(
            self.db.log_event,
            sess["caller_id"],
            candidate_sid,
            "setup",
            {"callSid": mask_call_sid(candidate_sid), "direction": direction, "simulator": self.is_simulator},
            expected_generation=gen,
            expected_writer_epoch=self.writer_epoch,
        )
        if not logged:
            self.session_stale = True
            await self._send_ws_safe({"type": "text", "token": "Unable to initialize case session.", "last": True})
            return

        self.setup_done = True
        self.call_sid = candidate_sid
        self.session_id = candidate_session
        self.caller_id = sess["caller_id"]
        self.active_line = int(sess["active_line"])
        self.session_generation = gen
        self.history_version = int(sess.get("history_version", 0))
        self.session_stale = False
        self.history = list(sess["history"])

        if self.is_simulator:
            await self._send_ws(
                {
                    "type": "session_ready",
                    "callerId": self.caller_id,
                    "caseToken": sess["reset_token"],
                }
            )

        if self._exhausted(sess):
            await self._end_call()
            return
        if hasattr(self.llm, "warmup") and self._can_play():
            self._spawn_bg(self.llm.warmup())
        if self.active_line != 1:
            await self._apply_voice_config(self.active_line)

        await self._emit_hud(
            "call_setup",
            {
                "resumedCallback": sess["turn_count"] > 0,
                "direction": direction,
                "callType": "WEB_SIMULATOR" if self.is_simulator else (_safe_scalar_str(msg.get("callType"), 32) or "PSTN"),
            },
        )
        if sess["turn_count"] > 0:
            char = CHARACTERS[self.active_line]
            recap = (
                f"Patch reconnected on line {char.line}, {char.name}. "
                f"You still have {len(sess['clues'])} clues logged and {sess['remaining_seconds']} seconds on backup batteries."
            )
            await self._send_text_utterance(recap)

    async def _apply_voice_config(self, target_line: int, play_click: bool = False) -> bool:
        if not self._can_play():
            return False
        char = CHARACTERS[target_line]
        updated = await asyncio.to_thread(
            self.db.set_active_line,
            self.caller_id,
            target_line,
            expected_generation=self.session_generation,
            expected_writer_epoch=self.writer_epoch,
        )
        if updated is None:
            self.session_stale = True
            return False
        if not self._can_play():
            return False
        self.active_line = target_line
        if play_click:
            await self._send_ws(
                {
                    "type": "play",
                    "source": self.settings.audio_url("patch-click.wav"),
                    "loop": 1,
                    "preemptible": False,
                    "interruptible": True,
                }
            )
        await self._send_ws(
            {
                "type": "config",
                "language": {
                    "code": "en-US",
                    "ttsProvider": char.tts_provider,
                    "voice": char.voice,
                    "transcriptionProvider": "Deepgram",
                    "speechModel": char.speech_model,
                    "hints": char.hints,
                },
            }
        )
        await self._emit_hud(
            "voice_switched",
            {"line": target_line, "character": char.name, "voice": char.voice},
        )
        return True

    async def switch_line(self, target_line: int) -> bool:
        if target_line not in CHARACTERS:
            return False
        return await self._apply_voice_config(target_line, play_click=True)

    async def _on_prompt(self, msg: dict[str, Any]) -> None:
        text = _safe_scalar_str(msg.get("voicePrompt"), 1000).strip()
        is_last = bool(msg.get("last", True))
        turn_state = _safe_scalar_str(msg.get("turnState"), 32) or ("end" if is_last else "interim")
        if not is_last:
            await self._emit_hud("caller_interim", {"text": text, "turnState": turn_state})
            return
        if not text:
            return
        await self._cancel_active_turn()
        if not self._can_play():
            return
        sess = await self._get_fresh_session()
        if sess is None:
            return
        if self._exhausted(sess):
            await self._end_call()
            return
        if self.completed_turns >= 40:
            await self._end_call("turn-limit")
            return
        if sess["history_version"] > self.history_version:
            self._adopt_committed_history(sess)
        self.completed_turns += 1

        prompt_logged = await asyncio.to_thread(
            self.db.log_event,
            self.caller_id,
            self.call_sid,
            "prompt",
            {"voicePrompt": text[:500], "turnState": turn_state},
            expected_generation=self.session_generation,
            expected_writer_epoch=self.writer_epoch,
        )
        if not prompt_logged:
            self.session_stale = True
            await self._send_ws_safe({"type": "text", "token": "Case was reset on another channel. Reconnect to start a fresh session.", "last": True})
            return
        await self._emit_hud("caller_final", {"text": text, "turnState": turn_state})

        if not self._can_play():
            return
        self.turn_seq += 1
        seq = self.turn_seq
        self.turn_task = asyncio.create_task(self._run_prompt_turn(text, seq))

    async def _cancel_active_turn(self) -> None:
        if self.turn_task and not self.turn_task.done():
            self.turn_task.cancel()
            try:
                await self.turn_task
            except asyncio.CancelledError:
                cur = asyncio.current_task()
                if cur is not None and cur.cancelling():
                    raise
        self.turn_task = None
        if self._commit_task is not None:
            try:
                await asyncio.shield(self._commit_task)
            except asyncio.CancelledError:
                cur = asyncio.current_task()
                if cur is not None and cur.cancelling():
                    raise
            except Exception:
                pass
            finally:
                if self._commit_task.done():
                    self._commit_task = None

    async def _persist_turn_commit(self, final_ttft: float | None, tick_seconds: int = 22) -> bool:
        saved_hist = await asyncio.to_thread(
            self.db.save_history,
            self.caller_id,
            self.history,
            tick_seconds=tick_seconds,
            ttft_ms=final_ttft,
            expected_generation=self.session_generation,
            expected_writer_epoch=self.writer_epoch,
            expected_history_version=self.history_version,
        )
        if saved_hist is None:
            return False
        self.history_version = int(saved_hist["history_version"])
        if self._exhausted(saved_hist):
            # This task is shielded. A simultaneous prompt or hangup must not
            # cancel the terminal transition after the debit has committed.
            await self._send_ws_safe({"type": "text", "token": "", "last": True})
            await self._end_call()
        return True

    def _adopt_committed_history(self, fresh: dict[str, Any]) -> None:
        self.history = fresh["history"]
        self.history_version = fresh["history_version"]
        # Local indexes cannot identify an utterance in another committed list.
        self._last_model_turn_idx = None
        self._last_model_text = ""
        self._speaker_line = None
        self._barge_in_applied_turn = None

    async def _reconcile_history_version(self) -> bool:
        fresh = await self._get_fresh_session()
        if fresh is None or fresh["history_version"] <= self.history_version:
            return False
        self._adopt_committed_history(fresh)
        return True

    async def _run_prompt_turn(self, caller_text: str, seq: int) -> None:
        if not self._can_play():
            return
        self.current_spoken_chunks = []
        self._speaker_line = None
        self._speech_offset = 0
        self._barge_in_applied_turn = None
        self._non_history_utterance_active = False
        char_before = self.active_line
        self.history.append(
            {"role": "user", "parts": [{"text": f"[To Line {char_before} {CHARACTERS[char_before].name}]: {caller_text}"}]}
        )
        model_turn_idx = len(self.history)
        self.history.append({"role": "model", "parts": [{"text": ""}]})
        self._active_model_turn_idx = model_turn_idx
        self._last_model_turn_idx = model_turn_idx
        self._last_model_text = ""

        def _ensure_nonempty_model_turn() -> None:
            if 0 <= model_turn_idx < len(self.history):
                parts = self.history[model_turn_idx].get("parts")
                if isinstance(parts, list) and parts and isinstance(parts[0], dict):
                    if not str(parts[0].get("text") or "").strip():
                        parts[0]["text"] = "[Interrupted before reply started]"

        async def _run_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
            if seq != self.turn_seq or not self._can_play():
                return {"ok": False, "stale_generation": True}
            res = await self.tool_executor.execute(
                name,
                args,
                self.caller_id,
                expected_generation=self.session_generation,
                active_line=self.active_line,
            )
            if res.get("stale_generation"):
                self.session_stale = True
                return res
            tool_logged = await asyncio.to_thread(
                self.db.log_event,
                self.caller_id,
                self.call_sid,
                "tool",
                {"name": name, "args": args, "result": res},
                expected_generation=self.session_generation,
                expected_writer_epoch=self.writer_epoch,
            )
            if not tool_logged:
                self.session_stale = True
                return res
            await self._emit_hud(
                "tool_call",
                {"tool": name, "result": sanitize_tool_hud_result(name, res)},
            )
            return res

        try:
            ttft_ms: float | None = None
            async with contextlib.aclosing(
                self.llm.stream_turn(
                    system_prompt=self._build_system_prompt,
                    contents=self.history[:model_turn_idx],
                    tool_declarations=TOOL_DECLARATIONS,
                    tool_runner=_run_tool,
                )
            ) as stream:
                async for event in stream:
                    if seq != self.turn_seq or not self._can_play():
                        return
                    if event.kind == "text" and event.text:
                        await self._send_ws(
                            {
                                "type": "text",
                                "token": event.text,
                                "last": False,
                                "interruptible": True,
                                "preemptible": False,
                            }
                        )
                        if not self._can_play():
                            return
                        if self._speaker_line != self.active_line:
                            self._speech_offset = len(self._last_model_text)
                            self._speaker_line = self.active_line
                        self.current_spoken_chunks.append(event.text)
                        self._last_model_text += event.text
                        self.history[model_turn_idx]["parts"][0]["text"] = self._last_model_text
                        if ttft_ms is None and event.ttft_ms is not None:
                            ttft_ms = event.ttft_ms
                        await self._emit_hud(
                            "agent_token",
                            {
                                "token": event.text,
                                "ttftMs": _safe_optional_float(event.ttft_ms),
                            },
                        )
                    elif event.kind == "done":
                        full_spoken = "".join(self.current_spoken_chunks).strip()
                        if not full_spoken:
                            full_spoken = CHARACTERS[self.active_line].greeting
                            await self._send_ws(
                                {
                                    "type": "text",
                                    "token": full_spoken,
                                    "last": False,
                                    "interruptible": True,
                                    "preemptible": False,
                                }
                            )
                            self._non_history_utterance_active = True
                            self.history[model_turn_idx]["parts"][0]["text"] = full_spoken
                        if not self._can_play():
                            return
                        final_ttft = _safe_optional_float(event.ttft_ms) or _safe_optional_float(ttft_ms)
                        self._commit_task = asyncio.create_task(self._persist_turn_commit(final_ttft, 22))
                        committed = await asyncio.shield(self._commit_task)
                        self._commit_task = None
                        if not committed:
                            self.session_stale = True
                            await self._send_ws_safe({"type": "text", "token": "Session conflict detected; reconnect to continue.", "last": True})
                            return
                        if not self.ended:
                            await self._send_ws({"type": "text", "token": "", "last": True})
                        await self._emit_hud(
                            "agent_done",
                            {
                                "fullText": full_spoken,
                                "character": CHARACTERS[self.active_line].name,
                                "ttftMs": final_ttft if final_ttft is not None else 0.0,
                            },
                        )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self._can_play():
                return
            logger.exception("Switchboard turn error: %s", exc)
            err = "Line noise cut that transmission. Repeat your question."
            self.history[model_turn_idx]["parts"][0]["text"] = err
            self._non_history_utterance_active = True
            await self._send_ws_safe({"type": "text", "token": err, "last": False, "interruptible": True, "preemptible": False})
            await self._send_ws_safe({"type": "text", "token": "", "last": True})
        finally:
            self._active_model_turn_idx = None
            _ensure_nonempty_model_turn()

    async def _on_interrupt(self, msg: dict[str, Any]) -> None:
        self.turn_seq += 1
        await self._cancel_active_turn()
        if not self._can_play():
            return
        sess = await self._get_fresh_session()
        if sess is None:
            return
        if self._exhausted(sess):
            await self._end_call()
            return
        if sess["history_version"] > self.history_version:
            self._adopt_committed_history(sess)
        duration_ms = _safe_int(msg.get("durationUntilInterruptMs"), 0, 0, 600_000)

        for attempt in range(2):
            target = self._last_model_turn_idx
            speaker = self._speaker_line
            prefix = ""
            history = self.history.copy()
            if (
                not self._non_history_utterance_active
                and speaker is not None and target is not None
                and self._barge_in_applied_turn != target
                and 0 <= target < len(history)
                and history[target].get("role") == "model"
            ):
                prefix = _verified_prefix(
                    self._last_model_text[self._speech_offset:], msg.get("utteranceUntilInterrupt")
                )
                if prefix:
                    heard = self._last_model_text[:self._speech_offset] + prefix
                    history[target] = {"role": "model", "parts": [{"text": heard}]}
            res = await asyncio.to_thread(
                self.db.record_interrupt_atomically,
                self.caller_id,
                self.call_sid,
                speaker if prefix else self.active_line,
                10 if prefix else 0,
                history,
                prefix,
                duration_ms,
                expected_generation=self.session_generation,
                expected_writer_epoch=self.writer_epoch,
                expected_history_version=self.history_version,
            )
            if res is not None:
                self.history = history
                self.history_version = res["session"]["history_version"]
                if prefix:
                    self._barge_in_applied_turn = target
                await self._emit_hud(
                    "barge_in",
                    {"utteranceUntilInterrupt": prefix, "durationUntilInterruptMs": duration_ms,
                     "newStress": res["new_stress"]},
                )
                return
            if attempt or not await self._reconcile_history_version():
                self.session_stale = True
                return

    async def _on_dtmf(self, msg: dict[str, Any]) -> None:
        digit = _safe_scalar_str(msg.get("digit"), 8).strip()
        if digit in ("1", "2", "3", "*", "0"):
            await self._cancel_active_turn()
        if not self._can_play():
            return
        sess = await self._get_fresh_session()
        if sess is None:
            return
        if self._exhausted(sess):
            await self._end_call()
            return
        dtmf_logged = await asyncio.to_thread(
            self.db.log_event,
            self.caller_id,
            self.call_sid,
            "dtmf",
            {"digit": digit},
            expected_generation=self.session_generation,
            expected_writer_epoch=self.writer_epoch,
        )
        if not dtmf_logged:
            self.session_stale = True
            await self._send_ws_safe({"type": "text", "token": "Case was reset on another channel. Reconnect to start a fresh session.", "last": True})
            return
        await self._emit_hud("dtmf", {"digit": digit})

        if digit in ("1", "2", "3"):
            target = int(digit)
            switched = await self._apply_voice_config(target, play_click=True)
            if switched:
                await self._send_text_utterance(CHARACTERS[target].greeting)
            else:
                await self._send_ws_safe({"type": "text", "token": "Case was reset on another channel. Reconnect to start a fresh session.", "last": True})
            return

        if digit == "*":
            clue_names = ", ".join(c["clue_id"] for c in sess["clues"]) or "none yet"
            contra_names = ", ".join(x["contradiction_id"] for x in sess["contradictions"]) or "none yet"
            summary = (
                f"Evidence board recap: Clues logged: {clue_names}. "
                f"Contradictions proven: {contra_names}. "
                f"Battery clock stands at {sess['remaining_seconds']} seconds."
            )
            await self._send_text_utterance(summary)
            return

        if digit == "0":
            await self._send_ws(
                {
                    "type": "play",
                    "source": self.settings.audio_url("alarm-pulse.wav"),
                    "loop": 1,
                    "preemptible": False,
                    "interruptible": True,
                }
            )
            prompt_verdict = (
                "Final grid lockout armed. Speak the name or line number of the person behind the Sector 9 sabotage and state your reason."
            )
            await self._send_text_utterance(prompt_verdict)

    async def _send_text_utterance(self, text: str) -> None:
        self._non_history_utterance_active = True
        await self._send_ws(
            {
                "type": "text",
                "token": text,
                "last": False,
                "interruptible": True,
                "preemptible": False,
            }
        )
        await self._send_ws({"type": "text", "token": "", "last": True})
        await self._emit_hud(
            "agent_done",
            {"fullText": text, "character": CHARACTERS[self.active_line].name},
        )

    async def close(self) -> None:
        await self._cancel_active_turn()
        for task in list(self._bg_tasks):
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=2.0)
            except Exception:
                pass
        if not self.setup_done or self._closed:
            return
        try:
            if not self._owns_writer():
                return
            if not self.ended:
                saved = await asyncio.to_thread(
                    self.db.save_history,
                    self.caller_id,
                    self.history,
                    tick_seconds=0,
                    expected_generation=self.session_generation,
                    expected_writer_epoch=self.writer_epoch,
                    expected_history_version=self.history_version,
                )
                if saved is not None:
                    self.history_version = saved["history_version"]
                elif not await self._reconcile_history_version():
                    self.session_stale = True
                    return
            await self._emit_hud("call_disconnected", {})
        finally:
            self._closed = True
            await asyncio.to_thread(
                self.db.release_writer, self.caller_id, self.session_generation, self.writer_epoch
            )
