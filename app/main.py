"""FastAPI entrypoint for Switchboard Nine — Twilio ConversationRelay + 1989 CRT Companion HUD."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import subprocess
import time
from collections import OrderedDict, deque
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qsl
from xml.sax.saxutils import quoteattr

import httpx
from fastapi import FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, ValidationError

from app.audio import ensure_audio_assets
from app.config import Settings
from app.cr_protocol import SwitchboardCallSession, redact_session_for_hud
from app.db import MysteryDB, normalize_caller_id
from app.llm import VertexStreamingClient
from app.security import (
    SlidingWindowRateLimiter,
    constant_time_equal,
    extract_client_ip,
    hash_token,
    mint_ws_setup_token,
    validate_call_sid,
    validate_e164,
    validate_outbound_phone,
    verify_sim_origin,
    verify_twilio_signature,
    verify_websocket_twilio_signature,
)
from app.story import CHARACTERS, CLUES, CONTRADICTIONS

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).resolve().parent.parent / "static"
_VALID_TWILIO_CA_SID_RE = re.compile(r"^CA[0-9a-fA-F]{32}$", re.ASCII)
_MAX_WEBHOOK_BODY_BYTES = 16_384
_PUBLIC_SCOPE = "__PUBLIC__"
_HUD_ACCESS_REVOKED = 4403
_HUD_THROTTLED = 4429


async def _read_bounded_bytes(request: Request, max_bytes: int = _MAX_WEBHOOK_BODY_BYTES) -> bytes:
    """Reject the first over-limit chunk without buffering it or draining the stream."""
    lengths = request.headers.getlist("content-length")
    if lengths:
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]+", lengths[0]):
            raise HTTPException(status_code=400, detail="Invalid Content-Length")
        size = lengths[0].lstrip("0") or "0"
        if len(size) > len(str(max_bytes)) or int(size) > max_bytes:
            raise HTTPException(status_code=413, detail="Payload too large")
    body = bytearray()
    async for chunk in request.stream():
        if len(chunk) > max_bytes - len(body):
            raise HTTPException(status_code=413, detail="Payload too large")
        body.extend(chunk)
    return bytes(body)


async def _read_bounded_form(request: Request, max_bytes: int = _MAX_WEBHOOK_BODY_BYTES) -> dict[str, str]:
    raw = await _read_bounded_bytes(request, max_bytes)
    if not raw:
        return {}
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/x-www-form-urlencoded":
        raise HTTPException(status_code=415, detail="Expected URL-encoded Twilio form")
    try:
        pairs = parse_qsl(raw.decode("utf-8"), keep_blank_values=True, errors="strict")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid form encoding") from None
    params: dict[str, str] = {}
    for name, value in pairs:
        if name in params:
            raise HTTPException(status_code=400, detail="Duplicate form field")
        params[name] = value
    return params


def _public_spoiler_free_session(safe_sess: dict[str, Any]) -> dict[str, Any]:
    """Strip clue details, contradiction summaries, and verdict spoilers for unauthenticated viewers."""
    return {
        "caller_id": "***",
        "active_line": safe_sess.get("active_line", 1),
        "remaining_seconds": safe_sess.get("remaining_seconds", 600),
        "clues": [],
        "contradictions": [],
        "stress": safe_sess.get("stress", {}),
        "verdict": None,
        "clues_count": len(safe_sess.get("clues") or []),
        "contradictions_count": len(safe_sess.get("contradictions") or []),
        "turn_count": safe_sess.get("turn_count", 0),
        "barge_in_count": safe_sess.get("barge_in_count", 0),
        "last_ttft_ms": safe_sess.get("last_ttft_ms"),
    }


def _resolve_app_revision() -> str:
    env_rev = os.getenv("APP_REVISION", "").strip()
    if env_rev:
        return env_rev[:12]
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=STATIC_DIR.parent,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except Exception:
        return "unknown"


APP_REVISION = _resolve_app_revision()


def _redacted_catalogs(sess: dict[str, Any]) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, str]]]:
    raw_clues = sess.get("clues") if isinstance(sess.get("clues"), list) else []
    raw_contras = sess.get("contradictions") if isinstance(sess.get("contradictions"), list) else []
    found_clues = {
        c["clue_id"]
        for c in raw_clues
        if isinstance(c, dict) and isinstance(c.get("clue_id"), str)
    }
    found_contras = {
        x["contradiction_id"]
        for x in raw_contras
        if isinstance(x, dict) and isinstance(x.get("contradiction_id"), str)
    }
    clues = {
        cid: {
            "title": meta["title"] if cid in found_clues else f"Locked Clue {cid}",
            "fact": meta["fact"] if cid in found_clues else "Locked — interrogate suspects",
        }
        for cid, meta in CLUES.items()
    }
    contras = {
        xid: {
            "title": meta["title"] if xid in found_contras else f"Locked Contradiction {xid}",
            "summary": meta["summary"] if xid in found_contras else "Unproven contradiction",
        }
        for xid, meta in CONTRADICTIONS.items()
    }
    return clues, contras


class OutboundCallRequest(BaseModel):
    to: str = Field(..., description="Destination US/CA E.164 phone number")
    consent: bool = Field(default=False, description="Explicit recipient consent confirmation")


def _read_case(db: MysteryDB, caller_id: str, token: str, *, operator: bool = False) -> dict[str, Any] | None:
    # get_session reads the credential, generation and data in a single SQLite SELECT.
    sess = db.get_session(caller_id)
    if not sess or sess["caller_id"] != caller_id:
        return None
    return sess if operator or constant_time_equal(token, sess["reset_token"]) else None


@dataclass(frozen=True)
class _CaseKey:
    caller_id: str
    generation: int
    token_digest: str

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> _CaseKey:
        return cls(row["caller_id"], int(row["session_generation"]), hash_token(row["reset_token"]))


_HudItem = tuple[str, dict[str, Any]]


@dataclass(frozen=True)
class _HudEvent:
    seq: int
    target: _CaseKey | None
    full: _HudItem
    public: _HudItem | None

    def for_client(self, client: _HudClient) -> _HudItem | None:
        # Replay and live delivery must apply exactly the same authorization.
        if client.case_key is not None:
            return self.full if self.target == client.case_key else None
        if client.scope_caller_id == _PUBLIC_SCOPE:
            return self.public
        if client.scope_caller_id is None:  # trusted internal observer
            return self.full
        return None


class _HudClient:
    def __init__(
        self,
        ws: WebSocket,
        max_queue_size: int,
        *,
        client_ip: str = "unknown",
        scope_caller_id: str | None = None,
    ) -> None:
        self.ws = ws
        self.client_ip = client_ip
        self.scope_caller_id = scope_caller_id
        self.case_key: _CaseKey | None = None
        self.queue: asyncio.Queue[_HudItem | None] = asyncio.Queue(maxsize=max_queue_size)
        self.task: asyncio.Task[None] | None = None


async def _safe_close_ws(ws: WebSocket, code: int = 1008) -> None:
    try:
        await asyncio.wait_for(ws.close(code=code), timeout=1.0)
    except Exception:
        pass


class HubManager:
    def __init__(
        self,
        *,
        max_queue_size: int = 64,
        send_timeout_sec: float = 2.0,
        max_clients: int = 32,
        max_clients_per_ip: int = 4,
        max_session_entries: int = 1024,
    ) -> None:
        self._clients: dict[WebSocket, _HudClient] = {}
        self._session_meta: OrderedDict[str, tuple[_CaseKey, int]] = OrderedDict()
        self._lock = asyncio.Lock()
        self._max_queue_size = max_queue_size
        self._send_timeout_sec = send_timeout_sec
        self._max_clients = max_clients
        self._max_clients_per_ip = max_clients_per_ip
        self._max_session_entries = max(32, int(max_session_entries))
        self._pending_clients = 0
        self._pending_by_ip: dict[str, int] = {}
        self._seq = 0
        self._history: deque[_HudEvent] = deque(maxlen=max(1, max_queue_size - 1))
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    @property
    def connections(self) -> set[WebSocket]:
        return set(self._clients.keys())

    def _spawn_bg(self, coro: Awaitable[Any]) -> None:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)

        def _done(t: asyncio.Task[Any]) -> None:
            self._bg_tasks.discard(t)
            if not t.cancelled():
                _ = t.exception()

        task.add_done_callback(_done)

    def _record_session_meta_locked(self, key: _CaseKey, hist_ver: int) -> None:
        self._session_meta[key.caller_id] = (key, hist_ver)
        self._session_meta.move_to_end(key.caller_id)
        while len(self._session_meta) > self._max_session_entries:
            self._session_meta.popitem(last=False)
        # Revalidate connected viewers against the same row used to build every
        # durable update. Cancel their pumps (including queued sends) on rotation.
        for client in list(self._clients.values()):
            old = client.case_key
            if old and old.caller_id == key.caller_id and old != key:
                self._evict_locked(client, code=_HUD_ACCESS_REVOKED)

    def _count_ip_locked(self, client_ip: str) -> int:
        active = sum(1 for c in self._clients.values() if c.client_ip == client_ip)
        return active + self._pending_by_ip.get(client_ip, 0)

    async def _pump(self, client: _HudClient) -> None:
        try:
            while True:
                item = await client.queue.get()
                if item is None:
                    break
                encoded_str, payload_obj = item
                if hasattr(client.ws, "send_text"):
                    await asyncio.wait_for(client.ws.send_text(encoded_str), timeout=self._send_timeout_sec)
                else:
                    await asyncio.wait_for(client.ws.send_json(payload_obj), timeout=self._send_timeout_sec)
        except asyncio.CancelledError:
            pass
        except Exception:
            if self._clients.get(client.ws) is client:
                self._clients.pop(client.ws, None)
            await _safe_close_ws(client.ws)

    def _evict_locked(self, client: _HudClient, *, code: int = 1008) -> None:
        self._clients.pop(client.ws, None)
        if client.task is not None and not client.task.done():
            client.task.cancel()
        try:
            self._spawn_bg(_safe_close_ws(client.ws, code))
        except RuntimeError:
            pass

    def _enqueue_scoped_locked(
        self,
        payload: dict[str, Any],
        *,
        target: _CaseKey | None = None,
        public_payload: dict[str, Any] | None = None,
    ) -> None:
        self._seq += 1
        event = _HudEvent(
            self._seq, target, (json.dumps(payload), payload),
            (json.dumps(public_payload), public_payload) if public_payload is not None else None,
        )
        self._history.append(event)
        for client in list(self._clients.values()):
            item = event.for_client(client)
            if item is None:
                continue
            try:
                client.queue.put_nowait(item)
            except asyncio.QueueFull:
                self._evict_locked(client)

    async def connect(
        self,
        ws: WebSocket,
        *,
        client_ip: str = "unknown",
        scope_caller_id: str | None = None,
    ) -> bool:
        await ws.accept()
        rejected = False
        async with self._lock:
            if len(self._clients) + self._pending_clients >= self._max_clients or (
                client_ip != "unknown" and self._count_ip_locked(client_ip) >= self._max_clients_per_ip
            ):
                rejected = True
            else:
                client = _HudClient(
                    ws,
                    self._max_queue_size,
                    client_ip=client_ip,
                    scope_caller_id=scope_caller_id,
                )
                self._clients[ws] = client
                client.task = asyncio.create_task(self._pump(client))
        if rejected:
            await _safe_close_ws(ws)
            return False
        return True

    async def connect_with_snapshot(
        self,
        ws: WebSocket,
        snapshot_builder: Callable[[], dict[str, Any]],
        *,
        private_snapshot: Callable[[], Awaitable[tuple[_CaseKey, dict[str, Any]]]] | None = None,
        client_ip: str = "unknown",
        scope_caller_id: str | None = None,
    ) -> bool:
        await ws.accept()
        reserved = False
        async with self._lock:
            if len(self._clients) + self._pending_clients >= self._max_clients or (
                client_ip != "unknown" and self._count_ip_locked(client_ip) >= self._max_clients_per_ip
            ):
                full = True
                snap_start_seq = self._seq
            else:
                full = False
                self._pending_clients += 1
                self._pending_by_ip[client_ip] = self._pending_by_ip.get(client_ip, 0) + 1
                reserved = True
                snap_start_seq = self._seq
        if full:
            await _safe_close_ws(ws)
            return False
        try:
            key = None
            if private_snapshot is not None:
                # The auth frame and DB read share the pending admission limit.
                key, snap = await private_snapshot()
            else:
                snap = await asyncio.to_thread(snapshot_builder)
            snap_item = (json.dumps(snap), snap)
            overflowed = False
            async with self._lock:
                client = _HudClient(
                    ws,
                    self._max_queue_size,
                    client_ip=client_ip,
                    scope_caller_id=scope_caller_id,
                )
                client.case_key = key
                if key is not None:
                    current = self._session_meta.get(key.caller_id)
                    if current and current[0].generation > key.generation:
                        raise PermissionError("Case reset during connection")
                    if not current or current[0].generation < key.generation:
                        self._record_session_meta_locked(key, -1)
                    elif current[0] != key:
                        raise PermissionError("Case credential rotated")
                try:
                    client.queue.put_nowait(snap_item)
                    for event in self._history:
                        if event.seq > snap_start_seq and (item := event.for_client(client)) is not None:
                            client.queue.put_nowait(item)
                except asyncio.QueueFull:
                    overflowed = True
                if not overflowed:
                    self._clients[ws] = client
                    client.task = asyncio.create_task(self._pump(client))
                    self._pending_clients = max(0, self._pending_clients - 1)
                    rem = self._pending_by_ip.get(client_ip, 1) - 1
                    if rem > 0:
                        self._pending_by_ip[client_ip] = rem
                    else:
                        self._pending_by_ip.pop(client_ip, None)
                    reserved = False
            if overflowed:
                await _safe_close_ws(ws)
                return False
            return True
        except HTTPException as exc:
            code = _HUD_THROTTLED if exc.status_code == 429 else _HUD_ACCESS_REVOKED
            await _safe_close_ws(ws, code)
            return False
        except PermissionError:
            await _safe_close_ws(ws, _HUD_ACCESS_REVOKED)
            return False
        except Exception:
            await _safe_close_ws(ws)
            return False
        finally:
            if reserved:
                async with self._lock:
                    self._pending_clients = max(0, self._pending_clients - 1)
                    rem = self._pending_by_ip.get(client_ip, 1) - 1
                    if rem > 0:
                        self._pending_by_ip[client_ip] = rem
                    else:
                        self._pending_by_ip.pop(client_ip, None)

    def disconnect(self, ws: WebSocket) -> None:
        client = self._clients.pop(ws, None)
        if client is not None:
            try:
                client.queue.put_nowait(None)
            except asyncio.QueueFull:
                if client.task is not None and not client.task.done():
                    client.task.cancel()

    async def close_all(self) -> None:
        async with self._lock:
            clients = list(self._clients.values())
            self._clients.clear()
        for client in clients:
            if client.task is not None and not client.task.done():
                client.task.cancel()
        for client in clients:
            if client.task is not None:
                try:
                    await client.task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass
        for task in list(self._bg_tasks):
            try:
                await task
            except Exception:
                pass

    async def broadcast(self, payload: dict[str, Any]) -> None:
        async with self._lock:
            # Unscoped internal events have no public or case-authorized representation.
            self._enqueue_scoped_locked(payload)

    async def broadcast_ephemeral_for_session(
        self,
        caller_id: str,
        payload: dict[str, Any],
        expected_generation: int,
    ) -> None:
        async with self._lock:
            # Deltas inherit only a verified generation. Never guess the key on
            # a cache miss or let a future generation reuse the previous digest.
            current = self._session_meta.get(caller_id)
            if not current or current[0].generation != expected_generation:
                # A new writer can become visible before its reset snapshot.
                # Revoke obsolete viewers even if the first notification is a delta.
                for client in list(self._clients.values()):
                    key = client.case_key
                    if key and key.caller_id == caller_id and key.generation < expected_generation:
                        self._evict_locked(client, code=_HUD_ACCESS_REVOKED)
                return
            enriched = dict(payload)
            enriched["sessionGeneration"] = expected_generation
            self._enqueue_scoped_locked(enriched, target=current[0])

    async def broadcast_for_session(
        self,
        payload: dict[str, Any],
        *,
        db: MysteryDB,
        caller_id: str,
        expected_generation: int,
    ) -> bool:
        sess = await asyncio.to_thread(db.get_session, caller_id)
        if sess is None or sess["caller_id"] != caller_id or int(sess["session_generation"]) != expected_generation:
            return False
        key = _CaseKey.from_row(sess)
        clues, contras = _redacted_catalogs(sess)
        safe_sess = redact_session_for_hud(sess)
        hist_ver = int(sess.get("history_version", 0))
        async with self._lock:
            prev = self._session_meta.get(caller_id)
            if prev and expected_generation < prev[0].generation:
                return False
            if prev and prev[0] == key and hist_ver < prev[1]:
                return True
            self._record_session_meta_locked(key, hist_ver)
            enriched = dict(payload)
            enriched["sessionGeneration"] = expected_generation
            enriched["session"] = safe_sess
            if payload.get("type") in ("tool_call", "board_updated", "agent_done", "barge_in", "call_setup", "voice_switched"):
                enriched["clueCatalog"] = clues
                enriched["contradictionCatalog"] = contras
            pub_payload = None
            if payload.get("type") in ("call_setup", "voice_switched", "dtmf", "barge_in", "call_disconnected"):
                # Never copy the wire event: even masked identifiers and interrupt prefixes are private.
                pub_payload = {"type": payload["type"], "session": _public_spoiler_free_session(safe_sess)}
                if payload["type"] == "voice_switched":
                    line = safe_sess["active_line"]
                    pub_payload.update(line=line, character=CHARACTERS[line].name, voice=CHARACTERS[line].voice)
            self._enqueue_scoped_locked(enriched, target=key, public_payload=pub_payload)
            return True

    async def broadcast_reset_snapshot(
        self,
        *,
        db: MysteryDB,
        caller_id: str,
        provided_token: str,
        operator_authorized: bool,
    ) -> dict[str, Any] | None:
        sess = await asyncio.to_thread(
            db.authorize_and_reset_session,
            caller_id,
            provided_token,
            operator_authorized=operator_authorized,
        )
        if sess is None:
            return None
        clues, contras = _redacted_catalogs(sess)
        safe_sess = redact_session_for_hud(sess)
        new_gen = int(sess["session_generation"])
        new_ver = int(sess.get("history_version", 0))
        async with self._lock:
            prev = self._session_meta.get(caller_id)
            if prev and new_gen <= prev[0].generation:
                return sess
            key = _CaseKey.from_row(sess)
            self._record_session_meta_locked(key, new_ver)
            self._enqueue_scoped_locked(
                {
                    "type": "snapshot",
                    "sessionGeneration": new_gen,
                    "session": safe_sess,
                    "clueCatalog": clues,
                    "contradictionCatalog": contras,
                },
                target=key,
                public_payload=None,
            )
            return sess


def create_app(
    settings: Settings | None = None,
    llm_override: Any | None = None,
) -> FastAPI:
    cfg = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        cfg.validate_public_origin()
        ensure_audio_assets(STATIC_DIR / "audio")
        if cfg.require_twilio_signature:
            if not validate_e164(cfg.twilio_phone_number) or cfg.twilio_phone_number.strip() != cfg.twilio_phone_number:
                raise ValueError("TWILIO_PHONE_NUMBER must be the project line in E.164 format for signed calls.")
            if not cfg.twilio_auth_token.strip():
                raise ValueError("TWILIO_AUTH_TOKEN is required for signed calls.")
            if not re.fullmatch(r"AC[0-9a-fA-F]{32}", cfg.twilio_account_sid):
                raise ValueError("TWILIO_ACCOUNT_SID is required for signed calls.")
        if cfg.require_twilio_signature and (cfg.enable_outbound_calls or bool(cfg.outbound_operator_token.strip())) and len(cfg.outbound_operator_token.strip()) < 24:
            raise ValueError("OUTBOUND_OPERATOR_TOKEN must be at least 24 characters when signature verification and outbound calling or operator auth are enabled.")

        db = MysteryDB(cfg.db_path)
        http_client = httpx.AsyncClient(timeout=10.0)
        llm = llm_override or VertexStreamingClient(
            adc_primary=cfg.vertex_adc_primary,
            adc_fallback=cfg.vertex_adc_fallback,
            project_primary=cfg.vertex_project_primary or cfg.google_cloud_project,
            project_fallback=cfg.vertex_project_fallback or cfg.google_cloud_project,
            primary_model=cfg.vertex_model,
            fallback_model=cfg.vertex_fallback_model,
        )
        if hasattr(llm, "warmup"):
            await llm.warmup()
        hub = HubManager()
        limiter = SlidingWindowRateLimiter(
            max_requests=cfg.outbound_rate_limit_max,
            window_seconds=cfg.outbound_rate_limit_window_sec,
        )
        sim_limiter = SlidingWindowRateLimiter(max_requests=20, window_seconds=300)
        op_auth_limiter = SlidingWindowRateLimiter(max_requests=20, window_seconds=300)
        app.state.settings = cfg
        app.state.db = db
        app.state.http = http_client
        app.state.llm = llm
        app.state.hub = hub
        app.state.limiter = limiter
        app.state.sim_limiter = sim_limiter
        app.state.op_auth_limiter = op_auth_limiter
        app.state.case_ip_limiter = SlidingWindowRateLimiter(max_requests=40, window_seconds=300)
        app.state.case_auth_limiter = SlidingWindowRateLimiter(max_requests=20, window_seconds=300)
        app.state.call_slots = asyncio.BoundedSemaphore(16)
        app.state.sim_lock = asyncio.Lock()
        app.state.sim_active = {"total": 0, "by_ip": {}}
        try:
            yield
        finally:
            await hub.close_all()
            await http_client.aclose()
            if llm_override is None and hasattr(llm, "close"):
                await llm.close()

    app = FastAPI(title="Switchboard Nine", version="0.1.0", lifespan=lifespan)
    ensure_audio_assets(STATIC_DIR / "audio")
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/health")
    async def health(request: Request) -> dict[str, Any]:
        llm: Any = request.app.state.llm
        return {
            "status": "ok",
            "service": "switchboard-nine",
            "revision": APP_REVISION,
            "public_base_url": cfg.public_base_url,
            "ws_url": cfg.ws_url,
            "vertex_configured": bool(getattr(llm, "configured", True)),
            "twilio_rest_configured": cfg.twilio_rest_configured,
            "simulator_available": not (cfg.require_twilio_signature or cfg.enable_outbound_calls),
            "outbound_available": bool(cfg.enable_outbound_calls and cfg.twilio_rest_configured and cfg.outbound_operator_token.strip()),
            "characters": len(CHARACTERS),
        }

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.post("/twiml")
    async def twiml_webhook(request: Request) -> Response:
        params = await _read_bounded_form(request)
        if not verify_twilio_signature(request, params, cfg):
            raise HTTPException(status_code=403, detail="Invalid Twilio signature")

        db: MysteryDB = request.app.state.db
        raw_sid = str(params.get("CallSid") or "").strip()
        from_phone = str(params.get("From") or "").strip()[:32]
        to_phone = str(params.get("To") or "")[:32]
        direction = str(params.get("Direction") or "inbound").strip()[:32] or "inbound"
        stir_verstat = str(params.get("StirVerstat") or "").strip()[:64]

        ws_param_xml = ""
        if cfg.require_twilio_signature and not validate_call_sid(raw_sid):
            raise HTTPException(status_code=400, detail="Invalid CallSid")
        if cfg.require_twilio_signature:
            account_sid = params.get("AccountSid")
            if not account_sid or account_sid != cfg.twilio_account_sid:
                return Response('<Response><Reject reason="busy" /></Response>', media_type="text/xml")
            if not from_phone or from_phone != params.get("From") or raw_sid != params.get("CallSid"):
                return Response('<Response><Reject reason="busy" /></Response>', media_type="text/xml")
            direction = str(params.get("Direction") or "")
            if direction == "inbound":
                permitted = validate_e164(cfg.twilio_phone_number) and to_phone == cfg.twilio_phone_number
            elif direction == "outbound-api" and cfg.enable_outbound_calls:
                target = await asyncio.to_thread(db.resolve_outbound_target, raw_sid)
                permitted = bool(target and target == to_phone and from_phone == cfg.twilio_phone_number)
            else:
                permitted = False
            if not permitted:
                return Response('<Response><Reject reason="busy" /></Response>', media_type="text/xml")
        if cfg.twilio_auth_token and validate_call_sid(raw_sid):
            now = int(time.time())
            grant = mint_ws_setup_token(cfg.twilio_auth_token, raw_sid, now + 300)
            expires = await asyncio.to_thread(
                db.admit_call, raw_sid, from_phone, to_phone, direction, stir_verstat, hash_token(grant), now,
                account_sid=cfg.twilio_account_sid,
            )
            if expires is None:
                return Response('<Response><Reject reason="busy" /></Response>', media_type="text/xml")
            ws_token = mint_ws_setup_token(cfg.twilio_auth_token, raw_sid, expires)
            ws_param_xml = f'\n      <Parameter name="wsToken" value={quoteattr(ws_token)} />'

        line1 = CHARACTERS[1]
        greeting = (
            "November 14, 1989. Sector 9 backup batteries hold ten minutes. "
            "Press one for dispatcher Mara Vance, two for engineer Hal Okafor, three for archivist June Park, "
            "or ask Mara directly."
        )
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            "<Response>\n"
            f"  <Connect action={quoteattr(cfg.connect_action_url)}>\n"
            "    <ConversationRelay\n"
            f"      url={quoteattr(cfg.ws_url)}\n"
            f"      welcomeGreeting={quoteattr(greeting)}\n"
            '      welcomeGreetingInterruptible="any"\n'
            '      language="en-US"\n'
            f"      ttsProvider={quoteattr(line1.tts_provider)}\n"
            f"      voice={quoteattr(line1.voice)}\n"
            '      transcriptionProvider="Deepgram"\n'
            f"      speechModel={quoteattr(line1.speech_model)}\n"
            f"      hints={quoteattr(line1.hints)}\n"
            '      turnDetection="true"\n'
            '      includeInPrompt="turn-state"\n'
            '      partialPrompts="true"\n'
            '      dtmfDetection="true"\n'
            '      reportInputDuringAgentSpeech="any"\n'
            '      interruptible="any"\n'
            '      interruptSensitivity="high"\n'
            '      echoPromptFiltering="true"\n'
            '      ignoreBackchannel="true"\n'
            '      events="speaker-events tokens-played config-updated">\n'
            "      <Failover>\n"
            '        <Language code="en-US" ttsProvider="Google" voice="en-US-Journey-O" transcriptionProvider="Google" speechModel="telephony" />\n'
            "      </Failover>\n"
            '      <Parameter name="app" value="switchboard-nine" />\n'
            f"{ws_param_xml.lstrip(chr(10)) + chr(10) if ws_param_xml else ''}"
            "    </ConversationRelay>\n"
            "  </Connect>\n"
            "</Response>\n"
        )
        return Response(content=xml, media_type="text/xml")

    @app.post("/connect-action")
    async def connect_action(request: Request) -> Response:
        params = await _read_bounded_form(request)
        if not verify_twilio_signature(request, params, cfg):
            raise HTTPException(status_code=403, detail="Invalid Twilio signature")
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            "<Response>\n"
            "  <Hangup />\n"
            "</Response>\n"
        )
        return Response(content=xml, media_type="text/xml")

    async def _run_relay_socket(websocket: WebSocket, *, is_simulator: bool) -> None:
        await websocket.accept()
        db: MysteryDB = websocket.app.state.db
        hub: HubManager = websocket.app.state.hub
        llm: Any = websocket.app.state.llm
        session = SwitchboardCallSession(
            websocket=websocket,
            db=db,
            settings=cfg,
            llm=llm,
            broadcast_hud=lambda payload: hub.broadcast(payload),
            is_simulator=is_simulator,
            broadcast_for_session=hub.broadcast_for_session,
            broadcast_ephemeral=hub.broadcast_ephemeral_for_session,
        )
        frame_limiter = SlidingWindowRateLimiter(max_requests=30, window_seconds=2)
        setup_deadline = time.monotonic() + 10.0
        idle_timeout = 180.0 if is_simulator else 300.0
        session_deadline = time.monotonic() + (600.0 if is_simulator else 900.0)
        try:
            while True:
                remaining = session_deadline - time.monotonic()
                if not session.setup_done:
                    remaining = min(remaining, setup_deadline - time.monotonic())
                if remaining <= 0:
                    try:
                        await websocket.send_json({"type": "end", "handoffData": '{"reasonCode":"session-timeout"}'})
                        await websocket.close(code=1000)
                    except Exception:
                        pass
                    break
                try:
                    ws_ev = await asyncio.wait_for(websocket.receive(), timeout=min(idle_timeout, remaining))
                except asyncio.TimeoutError:
                    try:
                        await websocket.send_json({"type": "end", "handoffData": '{"reasonCode":"idle-timeout"}'})
                        await websocket.close(code=1000)
                    except Exception:
                        pass
                    break
                if ws_ev.get("type") == "websocket.disconnect":
                    break
                if not frame_limiter.allow("ws"):
                    await websocket.close(code=1008)
                    break
                if ws_ev.get("bytes") is not None:
                    await websocket.close(code=1003)
                    break
                raw_text = ws_ev.get("text")
                if raw_text is None:
                    continue
                if len(raw_text.encode("utf-8")) > 8192:
                    await websocket.close(code=1009)
                    break
                try:
                    raw_msg = json.loads(raw_text)
                except (json.JSONDecodeError, ValueError, RecursionError):
                    continue
                if isinstance(raw_msg, dict):
                    await session.handle_message(raw_msg)
        except (WebSocketDisconnect, RuntimeError):
            pass
        except Exception as exc:
            logger.warning("Relay WS terminated abnormally (%s): %s", type(exc).__name__, exc)
            await _safe_close_ws(websocket)
        finally:
            await session.close()

    @app.websocket("/ws/call")
    async def ws_call(websocket: WebSocket) -> None:
        if not verify_websocket_twilio_signature(websocket, cfg):
            await websocket.close(code=1008)
            return
        slots = websocket.app.state.call_slots
        if slots.locked():
            await websocket.close(code=1013)
            return
        async with slots:
            await _run_relay_socket(websocket, is_simulator=False)

    @app.websocket("/ws/sim")
    async def ws_sim(websocket: WebSocket) -> None:
        if cfg.require_twilio_signature or cfg.enable_outbound_calls or not verify_sim_origin(websocket, cfg):
            await websocket.close(code=1008)
            return
        client_obj = getattr(websocket, "client", None)
        hdrs_obj = getattr(websocket, "headers", {})
        peer_host = client_obj.host if client_obj else None
        client_ip = extract_client_ip(peer_host, hdrs_obj.get("x-forwarded-for"))
        if not websocket.app.state.sim_limiter.allow(client_ip):
            await websocket.close(code=1008)
            return
        sim_lock: asyncio.Lock = websocket.app.state.sim_lock
        sim_active: dict[str, Any] = websocket.app.state.sim_active
        acquired = False
        async with sim_lock:
            ip_count = sim_active["by_ip"].get(client_ip, 0)
            if sim_active["total"] >= 16 or (client_ip != "unknown" and ip_count >= 4):
                acquired = False
            else:
                sim_active["total"] += 1
                sim_active["by_ip"][client_ip] = ip_count + 1
                acquired = True
        if not acquired:
            await websocket.close(code=1008)
            return
        try:
            await _run_relay_socket(websocket, is_simulator=True)
        finally:
            async with sim_lock:
                sim_active["total"] = max(0, sim_active["total"] - 1)
                rem = sim_active["by_ip"].get(client_ip, 1) - 1
                if rem > 0:
                    sim_active["by_ip"][client_ip] = rem
                else:
                    sim_active["by_ip"].pop(client_ip, None)

    @contextmanager
    def _auth_attempt(
        client_ip: str, provided_op: str, caller: str = "", case_token: str = "",
    ):
        # Operator guesses share one budget across callers, HTTP and both HUD routes.
        # Never let a second credential mask a failed operator guess.
        if provided_op:
            limiter = app.state.op_auth_limiter
            key = client_ip
        elif case_token:
            # Reserve before allocating a caller-specific key. Rotating caller IDs
            # must not let one peer consume the case table or the operator budget.
            ip_limiter = app.state.case_ip_limiter
            peer_stamp = ip_limiter.reserve(client_ip)
            if peer_stamp is None:
                raise HTTPException(status_code=429, detail="Too many failed authentication attempts.")
            limiter = app.state.case_auth_limiter
            key = f"{client_ip}|{caller}"
        else:
            raise HTTPException(status_code=403, detail="Authentication required.")
        stamp = limiter.reserve(key)
        if stamp is None:
            raise HTTPException(status_code=429, detail="Too many failed authentication attempts.")
        if provided_op:
            if not constant_time_equal(provided_op, cfg.outbound_operator_token):
                raise HTTPException(status_code=403, detail="Invalid operator token.")
            limiter.refund(key, stamp)
            yield True
        else:
            # The caller verifies the case token inside its read or atomic reset.
            # Only normal completion refunds the reservation.
            yield False
            limiter.refund(key, stamp)
            ip_limiter.refund(client_ip, peer_stamp)

    @app.websocket("/ws/hud")
    async def ws_hud(websocket: WebSocket) -> None:
        await _serve_hud(websocket, private=False)

    @app.websocket("/ws/hud/private")
    async def ws_private_hud(websocket: WebSocket) -> None:
        await _serve_hud(websocket, private=True)

    async def _serve_hud(websocket: WebSocket, *, private: bool) -> None:
        hub: HubManager = websocket.app.state.hub
        db: MysteryDB = websocket.app.state.db
        client = getattr(websocket, "client", None)
        headers = getattr(websocket, "headers", {})
        query = getattr(websocket, "query_params", {})
        client_ip = extract_client_ip(client.host if client else None, headers.get("x-forwarded-for"))
        if "token" in query or "caseToken" in query:
            await _safe_close_ws(websocket)
            return

        def _snapshot(row: dict[str, Any], *, public: bool) -> dict[str, Any]:
            clues, contras = _redacted_catalogs({} if public else row)
            session = redact_session_for_hud(row)
            return {
                "type": "snapshot",
                "session": _public_spoiler_free_session(session) if public else session,
                "characters": {str(k): {"name": v.name, "role": v.role, "voice": v.voice} for k, v in CHARACTERS.items()},
                "clueCatalog": clues,
                "contradictionCatalog": contras,
            }

        def _public_snapshot() -> dict[str, Any]:
            recent = db.list_recent_sessions(limit=1)
            return _snapshot(recent[0] if recent else {}, public=True)

        async def _private_snapshot() -> tuple[_CaseKey, dict[str, Any]]:
            # Browser credentials arrive only after upgrade. Non-browser clients
            # may supply a case or operator header with an explicit caller.
            caller = query.get("caller", "")
            token = headers.get("x-case-token", "")
            provided_op = headers.get("x-operator-token", "")
            if private and not token and not provided_op:
                frame = await asyncio.wait_for(websocket.receive_text(), timeout=5.0)
                if len(frame) > 1024:
                    raise PermissionError
                auth = json.loads(frame)
                if not isinstance(auth, dict) or auth.get("type") != "auth":
                    raise PermissionError
                caller, token = auth.get("callerId"), auth.get("caseToken")
            if not isinstance(caller, str) or not caller.strip() or len(caller) > 128:
                raise PermissionError
            if not isinstance(token, str) or len(token) > 128 or not (provided_op or token):
                raise PermissionError
            cid = normalize_caller_id(caller)
            try:
                with _auth_attempt(client_ip, provided_op, cid, token) as operator:
                    row = await asyncio.to_thread(_read_case, db, cid, token, operator=operator)
                    if row is None:
                        raise PermissionError
            except HTTPException as exc:
                if exc.status_code == 429:
                    raise
                raise PermissionError from None
            key = _CaseKey.from_row(row)
            snap = _snapshot(row, public=False)
            snap["sessionGeneration"] = key.generation
            # A concurrent delete/reset may have completed while building the snapshot.
            current = await asyncio.to_thread(db.get_session, cid)
            if current is None or _CaseKey.from_row(current) != key:
                raise PermissionError
            return key, snap

        scoped = private or bool(query.get("caller") or headers.get("x-case-token") or headers.get("x-operator-token"))
        if not await hub.connect_with_snapshot(
            websocket, _public_snapshot, client_ip=client_ip, scope_caller_id=_PUBLIC_SCOPE,
            private_snapshot=_private_snapshot if scoped else None,
        ):
            return
        try:
            frames = 0
            while True:
                await websocket.receive_text()
                frames += 1
                if frames > 16:
                    await _safe_close_ws(websocket)
                    break
        except Exception:
            pass
        finally:
            hub.disconnect(websocket)

    @app.get("/api/case/{caller_id}")
    async def get_case(caller_id: str, request: Request, response: Response) -> dict[str, Any]:
        db: MysteryDB = request.app.state.db
        norm_id = normalize_caller_id(caller_id)
        peer_host = request.client.host if request.client else None
        client_ip = extract_client_ip(peer_host, request.headers.get("x-forwarded-for"))
        provided_case = request.headers.get("X-Case-Token") or ""
        provided_op = request.headers.get("X-Operator-Token") or ""
        with _auth_attempt(client_ip, provided_op, norm_id, provided_case) as op_ok:
            sess = await asyncio.to_thread(_read_case, db, norm_id, provided_case, operator=op_ok)
            if sess is None:
                if op_ok:
                    raise HTTPException(status_code=404, detail="Case not found")
                raise HTTPException(status_code=403, detail="Invalid case token.")
        response.headers["Cache-Control"] = "no-store"
        clues, contras = _redacted_catalogs(sess)
        return {
            "session": redact_session_for_hud(sess),
            "clueCatalog": clues,
            "contradictionCatalog": contras,
        }

    @app.post("/api/case/{caller_id}/reset")
    async def reset_case(caller_id: str, request: Request, response: Response) -> dict[str, Any]:
        db: MysteryDB = request.app.state.db
        hub: HubManager = request.app.state.hub
        peer_host = request.client.host if request.client else None
        client_ip = extract_client_ip(peer_host, request.headers.get("x-forwarded-for"))
        norm_id = normalize_caller_id(caller_id)
        provided_token = request.headers.get("X-Case-Token") or ""
        provided_op = request.headers.get("X-Operator-Token") or ""
        with _auth_attempt(client_ip, provided_op, norm_id, provided_token) as op_ok:
            sess = await hub.broadcast_reset_snapshot(
                db=db,
                caller_id=norm_id,
                provided_token=provided_token,
                operator_authorized=op_ok,
            )
            if sess is None:
                raise HTTPException(status_code=403, detail="Invalid case token.")
        response.headers["Cache-Control"] = "no-store"
        safe_sess = redact_session_for_hud(sess)
        return {"ok": True, "session": safe_sess, "caseToken": sess["reset_token"]}

    @app.post("/api/outbound-call", openapi_extra={
        "requestBody": {"required": True, "content": {
            "application/json": {"schema": OutboundCallRequest.model_json_schema()}
        }}
    })
    async def api_outbound_call(request: Request) -> JSONResponse:
        raw_body = await _read_bounded_bytes(request)
        if not cfg.enable_outbound_calls:
            raise HTTPException(status_code=403, detail="Outbound demonstration calling is disabled.")
        peer_host = request.client.host if request.client else None
        client_ip = extract_client_ip(peer_host, request.headers.get("x-forwarded-for"))
        provided_op_token = request.headers.get("X-Operator-Token") or ""
        with _auth_attempt(client_ip, provided_op_token):
            pass
        try:
            body = OutboundCallRequest.model_validate_json(raw_body)
        except ValidationError:
            raise HTTPException(status_code=422, detail="Invalid outbound call request") from None
        if not body.consent:
            raise HTTPException(
                status_code=400,
                detail="Explicit recipient consent confirmation is required before dialing.",
            )
        target = body.to.strip()
        if not validate_outbound_phone(target):
            raise HTTPException(
                status_code=422,
                detail="Outbound demo calls support non-premium US/CA (+1) geographic numbers only.",
            )
        limiter: SlidingWindowRateLimiter = request.app.state.limiter
        if not limiter.allow(client_ip):
            raise HTTPException(status_code=429, detail="Rate limit exceeded; retry shortly.")
        if not cfg.twilio_rest_configured:
            return JSONResponse(
                status_code=503,
                content={
                    "ok": False,
                    "configured": False,
                    "detail": (
                        "Live PSTN outbound call awaits Twilio credentials in server environment; "
                        "use the built-in Switchboard Simulator on / to play over live WebSocket."
                    ),
                },
            )
        db: MysteryDB = request.app.state.db
        ok_slot, slot_info = await asyncio.to_thread(
            db.reserve_outbound_slot,
            target,
            cfg.max_daily_outbound_calls,
            cfg.outbound_dest_cooldown_sec,
        )
        if not ok_slot:
            detail = (
                "Daily outbound demonstration budget reached. Use the Browser Simulator instead."
                if slot_info == "daily_cap"
                else "Destination cooldown active. Wait before re-dialing the same number."
            )
            raise HTTPException(status_code=429, detail=detail)
        url = f"https://api.twilio.com/2010-04-01/Accounts/{cfg.twilio_account_sid}/Calls.json"
        http_client: httpx.AsyncClient = request.app.state.http
        try:
            resp = await http_client.post(
                url,
                data={
                    "To": target,
                    "From": cfg.twilio_phone_number,
                    "Url": f"{cfg.public_base_url.rstrip('/')}/twiml",
                    "Method": "POST",
                    "TimeLimit": "300",
                },
                auth=(cfg.twilio_account_sid, cfg.twilio_auth_token),
                timeout=10.0,
            )
        except httpx.TimeoutException:
            raise HTTPException(
                status_code=504,
                detail="Upstream Twilio REST request timed out; slot retained for safety.",
            )
        except httpx.RequestError:
            raise HTTPException(
                status_code=502,
                detail="Upstream Twilio REST request failed; slot retained for safety.",
            )
        if resp.status_code not in (200, 201):
            if resp.status_code in (400, 401, 403, 404, 422):
                await asyncio.to_thread(db.release_outbound_slot, slot_info)
            err_code: int | str = "unknown"
            try:
                raw_code = resp.json().get("code")
                if isinstance(raw_code, int) and not isinstance(raw_code, bool):
                    err_code = raw_code
            except Exception:
                pass
            logger.warning("Twilio outbound API rejected status=%s code=%s", resp.status_code, err_code)
            raise HTTPException(
                status_code=502,
                detail=f"Twilio API rejected request (status {resp.status_code}). Check number verification in Trial mode.",
            )
        try:
            data = resp.json()
        except ValueError:
            raise HTTPException(status_code=502, detail="Twilio API returned malformed JSON response.")
        if not isinstance(data, dict):
            raise HTTPException(status_code=502, detail="Twilio API returned invalid response object.")
        call_sid = str(data.get("sid") or "").strip()
        if not _VALID_TWILIO_CA_SID_RE.fullmatch(call_sid):
            raise HTTPException(status_code=502, detail="Twilio API response missing valid Call SID.")
        await asyncio.to_thread(db.finalize_outbound_slot, slot_info, call_sid)
        return JSONResponse(status_code=201, content={"ok": True, "callSid": call_sid})

    return app


app = create_app()
