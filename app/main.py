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
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Awaitable, Callable
from xml.sax.saxutils import quoteattr

import httpx
from fastapi import FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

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


async def _read_bounded_form(request: Request, max_bytes: int = _MAX_WEBHOOK_BODY_BYTES) -> dict[str, str]:
    """Enforce strict request body size cap before Starlette form parsing."""
    raw_len = request.headers.get("content-length")
    if raw_len is not None:
        try:
            if int(raw_len) > max_bytes:
                raise HTTPException(status_code=413, detail="Webhook payload too large")
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid Content-Length") from None
    body = await request.body()
    if len(body) > max_bytes:
        raise HTTPException(status_code=413, detail="Webhook payload too large")
    form = await request.form()
    return {str(k): str(v) for k, v in form.items()}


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
        "updated_at": safe_sess.get("updated_at", ""),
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
        self.queue: asyncio.Queue[tuple[str, dict[str, Any]] | None] = asyncio.Queue(maxsize=max_queue_size)
        self.task: asyncio.Task[None] | None = None


async def _safe_close_ws(ws: WebSocket) -> None:
    try:
        await asyncio.wait_for(ws.close(code=1008), timeout=1.0)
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
        self._session_meta: OrderedDict[str, tuple[int, int]] = OrderedDict()
        self._lock = asyncio.Lock()
        self._max_queue_size = max_queue_size
        self._send_timeout_sec = send_timeout_sec
        self._max_clients = max_clients
        self._max_clients_per_ip = max_clients_per_ip
        self._max_session_entries = max(32, int(max_session_entries))
        self._pending_clients = 0
        self._pending_by_ip: dict[str, int] = {}
        self._seq = 0
        self._history: deque[tuple[int, str | None, tuple[str, dict[str, Any]], tuple[str, dict[str, Any]] | None]] = deque(
            maxlen=max(1, max_queue_size - 1)
        )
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

    def _record_session_meta_locked(self, caller_id: str, gen: int, hist_ver: int) -> None:
        self._session_meta[caller_id] = (gen, hist_ver)
        self._session_meta.move_to_end(caller_id)
        while len(self._session_meta) > self._max_session_entries:
            self._session_meta.popitem(last=False)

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

    def _evict_locked(self, client: _HudClient) -> None:
        self._clients.pop(client.ws, None)
        if client.task is not None and not client.task.done():
            client.task.cancel()
        try:
            self._spawn_bg(_safe_close_ws(client.ws))
        except RuntimeError:
            pass

    def _enqueue_scoped_locked(
        self,
        payload: dict[str, Any],
        *,
        target_caller_id: str | None = None,
        public_payload: dict[str, Any] | None = None,
    ) -> None:
        self._seq += 1
        full_item = (json.dumps(payload), payload)
        pub_item = (json.dumps(public_payload), public_payload) if public_payload is not None else None
        self._history.append((self._seq, target_caller_id, full_item, pub_item))
        for client in list(self._clients.values()):
            scope = client.scope_caller_id
            if scope == _PUBLIC_SCOPE:
                if pub_item is None:
                    continue
                item = pub_item
            elif scope is None or target_caller_id is None or scope == target_caller_id:
                item = full_item
            else:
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
                try:
                    client.queue.put_nowait(snap_item)
                    for ev_seq, target_cid, full_item, pub_item in self._history:
                        if ev_seq <= snap_start_seq:
                            continue
                        if scope_caller_id == _PUBLIC_SCOPE:
                            if pub_item is not None:
                                client.queue.put_nowait(pub_item)
                        elif scope_caller_id is None or target_cid is None or scope_caller_id == target_cid:
                            client.queue.put_nowait(full_item)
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
            self._enqueue_scoped_locked(payload, target_caller_id=None, public_payload=payload)

    async def broadcast_ephemeral_for_session(
        self,
        caller_id: str,
        payload: dict[str, Any],
        expected_generation: int,
    ) -> None:
        async with self._lock:
            prev_gen, _ = self._session_meta.get(caller_id, (0, -1))
            if expected_generation < prev_gen:
                return
            enriched = dict(payload)
            enriched["sessionGeneration"] = expected_generation
            self._enqueue_scoped_locked(enriched, target_caller_id=caller_id, public_payload=None)

    async def broadcast_for_session(
        self,
        payload: dict[str, Any],
        *,
        db: MysteryDB,
        caller_id: str,
        expected_generation: int,
    ) -> bool:
        sess = await asyncio.to_thread(db.get_session, caller_id)
        if sess is None or int(sess["session_generation"]) != expected_generation:
            return False
        clues, contras = _redacted_catalogs(sess)
        safe_sess = redact_session_for_hud(sess)
        hist_ver = int(sess.get("history_version", 0))
        async with self._lock:
            prev_gen, prev_ver = self._session_meta.get(caller_id, (0, -1))
            if expected_generation < prev_gen:
                return False
            if expected_generation == prev_gen and hist_ver < prev_ver:
                return True
            self._record_session_meta_locked(caller_id, expected_generation, hist_ver)
            enriched = dict(payload)
            enriched["sessionGeneration"] = expected_generation
            enriched["session"] = safe_sess
            if payload.get("type") in ("tool_call", "board_updated", "agent_done", "barge_in", "call_setup", "voice_switched"):
                enriched["clueCatalog"] = clues
                enriched["contradictionCatalog"] = contras
            pub_payload = None
            if payload.get("type") in ("call_setup", "voice_switched", "dtmf", "barge_in", "call_disconnected"):
                pub_payload = dict(payload)
                pub_payload["sessionGeneration"] = expected_generation
                pub_payload["session"] = _public_spoiler_free_session(safe_sess)
            self._enqueue_scoped_locked(enriched, target_caller_id=caller_id, public_payload=pub_payload)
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
            prev_gen, _ = self._session_meta.get(caller_id, (0, -1))
            if new_gen <= prev_gen:
                return sess
            self._record_session_meta_locked(caller_id, new_gen, new_ver)
            self._enqueue_scoped_locked(
                {
                    "type": "snapshot",
                    "sessionGeneration": new_gen,
                    "session": safe_sess,
                    "clueCatalog": clues,
                    "contradictionCatalog": contras,
                },
                target_caller_id=caller_id,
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
        ensure_audio_assets(STATIC_DIR / "audio")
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
        to_phone = str(params.get("To") or "").strip()[:32]
        direction = str(params.get("Direction") or "inbound").strip()[:32] or "inbound"
        stir_verstat = str(params.get("StirVerstat") or "").strip()[:64]

        if cfg.require_twilio_signature:
            call_key = raw_sid or f"ANON-{int(time.time() * 1000)}"
            ok_inb, _ = await asyncio.to_thread(db.reserve_inbound_call, call_key, from_phone)
            if not ok_inb:
                return Response(
                    content='<?xml version="1.0" encoding="UTF-8"?>\n<Response>\n  <Reject reason="busy" />\n</Response>\n',
                    media_type="text/xml",
                )

        ws_param_xml = ""
        if cfg.twilio_auth_token and validate_call_sid(raw_sid):
            exp_ts = int(time.time()) + 300
            ws_token = mint_ws_setup_token(cfg.twilio_auth_token, raw_sid, exp_ts)
            await asyncio.to_thread(
                db.store_twiml_handshake,
                raw_sid,
                from_phone,
                to_phone,
                direction,
                stir_verstat,
                hash_token(ws_token),
                exp_ts,
            )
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
        idle_timeout = 180.0 if is_simulator else 300.0
        session_deadline = time.monotonic() + (600.0 if is_simulator else 900.0)
        try:
            while True:
                remaining = session_deadline - time.monotonic()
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
        await _run_relay_socket(websocket, is_simulator=False)

    @app.websocket("/ws/sim")
    async def ws_sim(websocket: WebSocket) -> None:
        if not verify_sim_origin(websocket, cfg):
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

    @app.websocket("/ws/hud")
    async def ws_hud(websocket: WebSocket) -> None:
        hub: HubManager = websocket.app.state.hub
        db: MysteryDB = websocket.app.state.db
        client_obj = getattr(websocket, "client", None)
        hdrs_obj = getattr(websocket, "headers", {})
        qp_obj = getattr(websocket, "query_params", {})
        peer_host = client_obj.host if client_obj else None
        client_ip = extract_client_ip(peer_host, hdrs_obj.get("x-forwarded-for"))
        req_caller = (qp_obj.get("caller") or "").strip()
        req_token = (qp_obj.get("token") or "").strip()
        op_hdr = hdrs_obj.get("x-operator-token") or ""

        scope_caller_id: str | None = _PUBLIC_SCOPE
        norm_req = normalize_caller_id(req_caller) if req_caller else ""
        if constant_time_equal(op_hdr, cfg.outbound_operator_token):
            scope_caller_id = norm_req or None
        elif norm_req and req_token and await asyncio.to_thread(db.verify_reset_token, norm_req, req_token):
            scope_caller_id = norm_req

        def _build_snapshot() -> dict[str, Any]:
            if scope_caller_id == _PUBLIC_SCOPE:
                sessions = db.list_recent_sessions(limit=1)
                base_sess = sessions[0] if sessions else {"session_generation": 1}
                clues, contras = _redacted_catalogs({})
                return {
                    "type": "snapshot",
                    "sessionGeneration": int(base_sess.get("session_generation", 1)),
                    "session": _public_spoiler_free_session(redact_session_for_hud(base_sess)),
                    "characters": {str(k): {"name": v.name, "role": v.role, "voice": v.voice} for k, v in CHARACTERS.items()},
                    "clueCatalog": clues,
                    "contradictionCatalog": contras,
                }
            target_sess = db.get_session(scope_caller_id) if scope_caller_id else None
            if target_sess is None:
                sessions = db.list_recent_sessions(limit=1)
                target_sess = sessions[0] if sessions else db.get_or_create_session("CALLER-DEFAULT")
            clues, contras = _redacted_catalogs(target_sess)
            return {
                "type": "snapshot",
                "sessionGeneration": int(target_sess["session_generation"]),
                "session": redact_session_for_hud(target_sess),
                "characters": {str(k): {"name": v.name, "role": v.role, "voice": v.voice} for k, v in CHARACTERS.items()},
                "clueCatalog": clues,
                "contradictionCatalog": contras,
            }

        if not await hub.connect_with_snapshot(
            websocket,
            _build_snapshot,
            client_ip=client_ip,
            scope_caller_id=scope_caller_id,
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
    async def get_case(caller_id: str, request: Request) -> dict[str, Any]:
        db: MysteryDB = request.app.state.db
        norm_id = normalize_caller_id(caller_id)
        peer_host = request.client.host if request.client else None
        client_ip = extract_client_ip(peer_host, request.headers.get("x-forwarded-for"))
        provided_case = request.headers.get("X-Case-Token") or ""
        provided_op = request.headers.get("X-Operator-Token") or ""
        op_ok = constant_time_equal(provided_op, cfg.outbound_operator_token)
        case_ok = bool(provided_case) and await asyncio.to_thread(db.verify_reset_token, norm_id, provided_case)
        if not (op_ok or case_ok):
            if not request.app.state.op_auth_limiter.allow(client_ip):
                raise HTTPException(status_code=429, detail="Too many failed case authentication attempts.")
            raise HTTPException(
                status_code=403,
                detail="Valid X-Case-Token or X-Operator-Token header required to read case state.",
            )
        sess = await asyncio.to_thread(db.get_session, norm_id)
        if sess is None:
            raise HTTPException(status_code=404, detail="Case not found")
        clues, contras = _redacted_catalogs(sess)
        return {
            "session": redact_session_for_hud(sess),
            "clueCatalog": clues,
            "contradictionCatalog": contras,
        }

    @app.post("/api/case/{caller_id}/reset")
    async def reset_case(caller_id: str, request: Request) -> dict[str, Any]:
        db: MysteryDB = request.app.state.db
        hub: HubManager = request.app.state.hub
        peer_host = request.client.host if request.client else None
        client_ip = extract_client_ip(peer_host, request.headers.get("x-forwarded-for"))
        norm_id = normalize_caller_id(caller_id)
        provided_token = request.headers.get("X-Case-Token") or ""
        provided_op = request.headers.get("X-Operator-Token") or ""
        op_ok = constant_time_equal(provided_op, cfg.outbound_operator_token)
        sess = await hub.broadcast_reset_snapshot(
            db=db,
            caller_id=norm_id,
            provided_token=provided_token,
            operator_authorized=op_ok,
        )
        if sess is None:
            if not request.app.state.op_auth_limiter.allow(client_ip):
                raise HTTPException(status_code=429, detail="Too many failed case reset attempts.")
            raise HTTPException(
                status_code=403,
                detail="Valid X-Case-Token or X-Operator-Token header is required to reset this investigation case.",
            )
        safe_sess = redact_session_for_hud(sess)
        return {"ok": True, "session": safe_sess, "caseToken": sess["reset_token"]}

    @app.post("/api/outbound-call")
    async def api_outbound_call(body: OutboundCallRequest, request: Request) -> JSONResponse:
        if not cfg.enable_outbound_calls:
            raise HTTPException(status_code=403, detail="Outbound demonstration calling is disabled.")
        peer_host = request.client.host if request.client else None
        client_ip = extract_client_ip(peer_host, request.headers.get("x-forwarded-for"))
        provided_op_token = request.headers.get("X-Operator-Token") or ""
        if not constant_time_equal(provided_op_token, cfg.outbound_operator_token):
            if not request.app.state.op_auth_limiter.allow(client_ip):
                raise HTTPException(status_code=429, detail="Too many failed operator authentication attempts.")
            raise HTTPException(status_code=403, detail="Valid X-Operator-Token header required for outbound dialing.")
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
