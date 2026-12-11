"""SQLite persistence keyed by Caller ID so Switchboard Nine survives hang-ups and callbacks."""

from __future__ import annotations

import json
import re
import secrets
import sqlite3
import threading
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from app.security import constant_time_equal
from app.story import CHARACTERS

_SESSION_COLS = (
    "caller_id, active_line, remaining_seconds, clues_json, contradictions_json, "
    "stress_json, history_json, verdict_json, turn_count, barge_in_count, "
    "last_ttft_ms, last_call_sid, reset_token, session_generation, history_version, updated_at"
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def normalize_caller_id(caller_phone: str | None) -> str:
    raw = (caller_phone or "").strip()
    if not raw:
        return "CALLER-DEFAULT"
    if raw.startswith("+"):
        return re.sub(r"[\s()-]+", "", raw)
    return raw


class MysteryDB:
    """Thread-safe SQLite WAL repository for caller sessions and switchboard telemetry."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_schema(self) -> None:
        with self._lock, closing(self._connect()) as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS caller_sessions (
                    caller_id TEXT PRIMARY KEY,
                    active_line INTEGER NOT NULL DEFAULT 1,
                    remaining_seconds INTEGER NOT NULL DEFAULT 600,
                    clues_json TEXT NOT NULL DEFAULT '[]',
                    contradictions_json TEXT NOT NULL DEFAULT '[]',
                    stress_json TEXT NOT NULL,
                    history_json TEXT NOT NULL DEFAULT '[]',
                    verdict_json TEXT,
                    turn_count INTEGER NOT NULL DEFAULT 0,
                    barge_in_count INTEGER NOT NULL DEFAULT 0,
                    last_ttft_ms REAL,
                    last_call_sid TEXT,
                    reset_token TEXT NOT NULL DEFAULT '',
                    session_generation INTEGER NOT NULL DEFAULT 1,
                    history_version INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS session_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    caller_id TEXT NOT NULL,
                    call_sid TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS outbound_calls (
                    call_sid TEXT PRIMARY KEY,
                    target_phone TEXT NOT NULL,
                    date_utc TEXT NOT NULL,
                    created_ts REAL NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS twiml_handshakes (
                    call_sid TEXT PRIMARY KEY,
                    from_phone TEXT NOT NULL,
                    to_phone TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    stir_verstat TEXT NOT NULL,
                    token_hash TEXT NOT NULL,
                    expires_at INTEGER NOT NULL,
                    consumed INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS inbound_calls (
                    call_id TEXT PRIMARY KEY,
                    from_phone TEXT NOT NULL,
                    date_utc TEXT NOT NULL,
                    created_ts REAL NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_sessions_updated_at ON caller_sessions(updated_at DESC);
                CREATE INDEX IF NOT EXISTS idx_session_events_id ON session_events(id DESC);
                """
            )
            for alter_sql in (
                "ALTER TABLE caller_sessions ADD COLUMN reset_token TEXT NOT NULL DEFAULT ''",
                "ALTER TABLE caller_sessions ADD COLUMN session_generation INTEGER NOT NULL DEFAULT 1",
                "ALTER TABLE caller_sessions ADD COLUMN history_version INTEGER NOT NULL DEFAULT 0",
            ):
                try:
                    conn.execute(alter_sql)
                except sqlite3.OperationalError:
                    pass

    def _default_stress_json(self) -> str:
        return json.dumps({str(k): v.default_stress for k, v in CHARACTERS.items()})

    def _get_or_create_in_tx(
        self, conn: sqlite3.Connection, cid: str, call_sid: str = ""
    ) -> sqlite3.Row:
        now = utc_now_iso()
        row = conn.execute(
            f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
        ).fetchone()
        if row is None:
            token = secrets.token_urlsafe(16)
            conn.execute(
                """
                INSERT INTO caller_sessions (
                    caller_id, active_line, remaining_seconds, clues_json,
                    contradictions_json, stress_json, history_json, verdict_json,
                    turn_count, barge_in_count, last_ttft_ms, last_call_sid,
                    reset_token, session_generation, history_version, updated_at
                ) VALUES (?, 1, 600, '[]', '[]', ?, '[]', NULL, 0, 0, NULL, ?, ?, 1, 0, ?)
                """,
                (cid, self._default_stress_json(), call_sid, token, now),
            )
            row = conn.execute(
                f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
            ).fetchone()
        return row

    def get_session(self, caller_phone: str) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            row = conn.execute(
                f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
            ).fetchone()
        return self._decode(row) if row is not None else None

    def create_unique_sim_session(self, call_sid: str = "") -> dict[str, Any]:
        now = utc_now_iso()
        default_stress = self._default_stress_json()
        with self._lock, closing(self._connect()) as conn:
            for _ in range(8):
                cid = f"SIM-{secrets.token_hex(6).upper()}"
                token = secrets.token_urlsafe(16)
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        """
                        INSERT INTO caller_sessions (
                            caller_id, active_line, remaining_seconds, clues_json,
                            contradictions_json, stress_json, history_json, verdict_json,
                            turn_count, barge_in_count, last_ttft_ms, last_call_sid,
                            reset_token, session_generation, history_version, updated_at
                        ) VALUES (?, 1, 600, '[]', '[]', ?, '[]', NULL, 0, 0, NULL, ?, ?, 1, 0, ?)
                        """,
                        (cid, default_stress, call_sid, token, now),
                    )
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    conn.execute(
                        """
                        DELETE FROM caller_sessions
                        WHERE caller_id LIKE 'SIM-%'
                          AND caller_id NOT IN (
                              SELECT caller_id FROM caller_sessions
                              WHERE caller_id LIKE 'SIM-%'
                              ORDER BY updated_at DESC, caller_id DESC
                              LIMIT 300
                          )
                        """
                    )
                    result = self._decode(row)
                    conn.commit()
                    return result
                except sqlite3.IntegrityError:
                    conn.rollback()
                    continue
                except Exception:
                    conn.rollback()
                    raise
        raise RuntimeError("Unable to allocate unique simulator session ID")

    def get_or_create_session(self, caller_phone: str, call_sid: str = "") -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        now = utc_now_iso()
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._get_or_create_in_tx(conn, cid, call_sid)
                updates: list[str] = []
                params: list[Any] = []
                if call_sid and row["last_call_sid"] != call_sid:
                    updates.append("last_call_sid = ?")
                    params.append(call_sid)
                if not row["reset_token"]:
                    updates.append("reset_token = ?")
                    params.append(secrets.token_urlsafe(16))
                if updates:
                    updates.append("updated_at = ?")
                    params.extend([now, cid])
                    conn.execute(
                        f"UPDATE caller_sessions SET {', '.join(updates)} WHERE caller_id = ?",
                        params,
                    )
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                result = self._decode(row)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def _decode(self, row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        return {
            "caller_id": row["caller_id"],
            "active_line": int(row["active_line"]),
            "remaining_seconds": int(row["remaining_seconds"]),
            "clues": json.loads(row["clues_json"]),
            "contradictions": json.loads(row["contradictions_json"]),
            "stress": json.loads(row["stress_json"]),
            "history": json.loads(row["history_json"]),
            "verdict": json.loads(row["verdict_json"]) if row["verdict_json"] else None,
            "turn_count": int(row["turn_count"]),
            "barge_in_count": int(row["barge_in_count"]),
            "last_ttft_ms": row["last_ttft_ms"],
            "last_call_sid": row["last_call_sid"],
            "reset_token": row["reset_token"],
            "session_generation": int(row["session_generation"]) if "session_generation" in keys else 1,
            "history_version": int(row["history_version"]) if "history_version" in keys else 0,
            "updated_at": row["updated_at"],
        }

    def save_history(
        self,
        caller_phone: str,
        history: list[dict[str, Any]],
        tick_seconds: int = 0,
        expected_generation: int | None = None,
        expected_history_version: int | None = None,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        trimmed = history[-24:]
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return None
                curr_ver = int(row["history_version"]) if "history_version" in row.keys() else 0
                if expected_history_version is not None and curr_ver != expected_history_version:
                    conn.rollback()
                    return None
                rem = max(0, int(row["remaining_seconds"]) - tick_seconds)
                turns = int(row["turn_count"]) + (1 if tick_seconds > 0 else 0)
                cur = conn.execute(
                    """
                    UPDATE caller_sessions
                    SET history_json = ?, remaining_seconds = ?, turn_count = ?,
                        history_version = history_version + 1, updated_at = ?
                    WHERE caller_id = ? AND session_generation = ? AND history_version = ?
                    """,
                    (
                        json.dumps(trimmed),
                        rem,
                        turns,
                        utc_now_iso(),
                        cid,
                        int(row["session_generation"]),
                        curr_ver,
                    ),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    return None
                updated = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                ).fetchone()
                result = self._decode(updated)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def set_active_line(
        self,
        caller_phone: str,
        line: int,
        expected_generation: int | None = None,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return None
                conn.execute(
                    "UPDATE caller_sessions SET active_line = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                    (line, utc_now_iso(), cid, int(row["session_generation"])),
                )
                updated = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                ).fetchone()
                result = self._decode(updated)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def reveal_clue(
        self,
        caller_phone: str,
        clue_id: str,
        note: str,
        expected_generation: int | None = None,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return {"ok": False, "stale_generation": True, "clue_id": clue_id}
                clues: list[dict[str, str]] = json.loads(row["clues_json"])
                already = any(c["clue_id"] == clue_id for c in clues)
                if not already:
                    clues.append({"clue_id": clue_id, "note": note, "found_at": utc_now_iso()})
                    conn.execute(
                        "UPDATE caller_sessions SET clues_json = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                        (json.dumps(clues), utc_now_iso(), cid, int(row["session_generation"])),
                    )
                result = {"ok": True, "already_known": already, "clue_id": clue_id, "total_clues": len(clues)}
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def log_contradiction(
        self,
        caller_phone: str,
        contradiction_id: str,
        summary: str,
        expected_generation: int | None = None,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return {
                            "ok": False,
                            "stale_generation": True,
                            "contradiction_id": contradiction_id,
                        }
                items: list[dict[str, str]] = json.loads(row["contradictions_json"])
                already = any(c["contradiction_id"] == contradiction_id for c in items)
                if not already:
                    items.append(
                        {"contradiction_id": contradiction_id, "summary": summary, "found_at": utc_now_iso()}
                    )
                    conn.execute(
                        "UPDATE caller_sessions SET contradictions_json = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                        (json.dumps(items), utc_now_iso(), cid, int(row["session_generation"])),
                    )
                result = {
                    "ok": True,
                    "already_known": already,
                    "contradiction_id": contradiction_id,
                    "total_contradictions": len(items),
                }
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def adjust_stress(
        self,
        caller_phone: str,
        line_number: int,
        delta: int,
        expected_generation: int | None = None,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return {"ok": False, "stale_generation": True, "line_number": line_number}
                stress: dict[str, int] = json.loads(row["stress_json"])
                key = str(line_number)
                new_val = max(0, min(100, int(stress.get(key, 20)) + delta))
                stress[key] = new_val
                conn.execute(
                    "UPDATE caller_sessions SET stress_json = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                    (json.dumps(stress), utc_now_iso(), cid, int(row["session_generation"])),
                )
                result = {"ok": True, "line_number": line_number, "stress": new_val}
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def increment_barge_in(
        self, caller_phone: str, expected_generation: int | None = None
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return None
                conn.execute(
                    "UPDATE caller_sessions SET barge_in_count = barge_in_count + 1, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                    (utc_now_iso(), cid, int(row["session_generation"])),
                )
                updated = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                ).fetchone()
                result = self._decode(updated)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def update_ttft(
        self,
        caller_phone: str,
        ttft_ms: float | None,
        expected_generation: int | None = None,
    ) -> None:
        if ttft_ms is None:
            return
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    conn.execute(
                        "UPDATE caller_sessions SET last_ttft_ms = ?, updated_at = ? WHERE caller_id = ?",
                        (round(ttft_ms, 1), utc_now_iso(), cid),
                    )
                else:
                    conn.execute(
                        "UPDATE caller_sessions SET last_ttft_ms = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                        (round(ttft_ms, 1), utc_now_iso(), cid, expected_generation),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def save_verdict(
        self,
        caller_phone: str,
        verdict: dict[str, Any],
        expected_generation: int | None = None,
    ) -> None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    conn.execute(
                        "UPDATE caller_sessions SET verdict_json = ?, updated_at = ? WHERE caller_id = ?",
                        (json.dumps(verdict), utc_now_iso(), cid),
                    )
                else:
                    conn.execute(
                        "UPDATE caller_sessions SET verdict_json = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                        (json.dumps(verdict), utc_now_iso(), cid, expected_generation),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def save_verdict_once(
        self,
        caller_phone: str,
        verdict: dict[str, Any],
        expected_generation: int | None = None,
    ) -> bool:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                    target_gen = int(row["session_generation"])
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return False
                    target_gen = expected_generation
                cur = conn.execute(
                    """
                    UPDATE caller_sessions
                    SET verdict_json = ?, updated_at = ?
                    WHERE caller_id = ? AND verdict_json IS NULL AND session_generation = ?
                    """,
                    (json.dumps(verdict), utc_now_iso(), cid, target_gen),
                )
                saved = cur.rowcount == 1
                conn.commit()
                return saved
            except Exception:
                conn.rollback()
                raise

    def evaluate_and_save_verdict_once(
        self,
        caller_phone: str,
        accused_line: int,
        reasoning: str,
        evaluator: Callable[..., dict[str, Any]],
        expected_generation: int | None = None,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is None:
                    row = self._get_or_create_in_tx(conn, cid)
                else:
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return {
                            "ok": False,
                            "stale_generation": True,
                            "message": "Session was reset; stale verdict rejected.",
                        }
                if row["verdict_json"] is not None:
                    existing = json.loads(row["verdict_json"])
                    conn.rollback()
                    return {
                        "ok": False,
                        "already_submitted": True,
                        "verdict": existing,
                        "message": "Case verdict already locked. Reset case to replay.",
                    }
                clues = json.loads(row["clues_json"])
                contras = json.loads(row["contradictions_json"])
                verdict = evaluator(
                    accused_line=accused_line,
                    reasoning=reasoning,
                    discovered_clues=[c["clue_id"] for c in clues],
                    discovered_contradictions=[x["contradiction_id"] for x in contras],
                )
                cur = conn.execute(
                    """
                    UPDATE caller_sessions
                    SET verdict_json = ?, updated_at = ?
                    WHERE caller_id = ? AND verdict_json IS NULL AND session_generation = ?
                    """,
                    (json.dumps(verdict), utc_now_iso(), cid, int(row["session_generation"])),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    return {
                        "ok": False,
                        "stale_generation": True,
                        "message": "Unable to commit verdict atomically.",
                    }
                conn.commit()
                return {"ok": True, **verdict}
            except Exception:
                conn.rollback()
                raise

    def verify_reset_token(self, caller_phone: str, token: str | None) -> bool:
        cid = normalize_caller_id(caller_phone)
        provided = token.strip() if isinstance(token, str) else ""
        if not provided:
            return False
        with self._lock, closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT reset_token FROM caller_sessions WHERE caller_id = ?", (cid,)
            ).fetchone()
        if not row or not row["reset_token"]:
            return False
        return constant_time_equal(provided, str(row["reset_token"]))

    def authorize_and_resume_sim_session(
        self, caller_phone: str, provided_token: str | None, call_sid: str = ""
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        if not cid.startswith("SIM-"):
            return None
        provided = provided_token.strip() if isinstance(provided_token, str) else ""
        if not provided:
            return None
        now = utc_now_iso()
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                ).fetchone()
                if row is None or not constant_time_equal(provided, str(row["reset_token"] or "")):
                    conn.rollback()
                    return None
                if call_sid:
                    conn.execute(
                        "UPDATE caller_sessions SET last_call_sid = ?, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
                        (call_sid, now, cid, int(row["session_generation"])),
                    )
                    row = conn.execute(
                        f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                    ).fetchone()
                result = self._decode(row)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def authorize_and_reset_session(
        self, caller_phone: str, provided_token: str | None, *, operator_authorized: bool = False
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        provided = provided_token.strip() if isinstance(provided_token, str) else ""
        now = utc_now_iso()
        default_stress = self._default_stress_json()
        new_token = secrets.token_urlsafe(16)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT reset_token, session_generation FROM caller_sessions WHERE caller_id = ?",
                    (cid,),
                ).fetchone()
                token_ok = bool(
                    row is not None and constant_time_equal(provided, str(row["reset_token"] or ""))
                )
                if not (operator_authorized or token_ok):
                    conn.rollback()
                    return None
                next_gen = (int(row["session_generation"]) if row is not None else 0) + 1
                conn.execute("DELETE FROM caller_sessions WHERE caller_id = ?", (cid,))
                conn.execute("DELETE FROM session_events WHERE caller_id = ?", (cid,))
                conn.execute(
                    """
                    INSERT INTO caller_sessions (
                        caller_id, active_line, remaining_seconds, clues_json,
                        contradictions_json, stress_json, history_json, verdict_json,
                        turn_count, barge_in_count, last_ttft_ms, last_call_sid,
                        reset_token, session_generation, history_version, updated_at
                    ) VALUES (?, 1, 600, '[]', '[]', ?, '[]', NULL, 0, 0, NULL, '', ?, ?, 0, ?)
                    """,
                    (cid, default_stress, new_token, next_gen, now),
                )
                new_row = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                ).fetchone()
                result = self._decode(new_row)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def reset_session(self, caller_phone: str) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        now = utc_now_iso()
        default_stress = self._default_stress_json()
        new_token = secrets.token_urlsafe(16)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    "SELECT session_generation FROM caller_sessions WHERE caller_id = ?",
                    (cid,),
                ).fetchone()
                next_gen = (int(row["session_generation"]) if row is not None else 0) + 1
                conn.execute("DELETE FROM caller_sessions WHERE caller_id = ?", (cid,))
                conn.execute("DELETE FROM session_events WHERE caller_id = ?", (cid,))
                conn.execute(
                    """
                    INSERT INTO caller_sessions (
                        caller_id, active_line, remaining_seconds, clues_json,
                        contradictions_json, stress_json, history_json, verdict_json,
                        turn_count, barge_in_count, last_ttft_ms, last_call_sid,
                        reset_token, session_generation, history_version, updated_at
                    ) VALUES (?, 1, 600, '[]', '[]', ?, '[]', NULL, 0, 0, NULL, '', ?, ?, 0, ?)
                    """,
                    (cid, default_stress, new_token, next_gen, now),
                )
                new_row = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
                ).fetchone()
                result = self._decode(new_row)
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def list_recent_sessions(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._lock, closing(self._connect()) as conn:
            rows = conn.execute(
                f"SELECT {_SESSION_COLS} FROM caller_sessions ORDER BY updated_at DESC LIMIT ?", (limit,)
            ).fetchall()
        return [self._decode(r) for r in rows]

    def log_event(
        self,
        caller_phone: str,
        call_sid: str,
        event_type: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
    ) -> bool:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None:
                    row = conn.execute(
                        "SELECT session_generation FROM caller_sessions WHERE caller_id = ?",
                        (cid,),
                    ).fetchone()
                    if row is None or int(row["session_generation"]) != expected_generation:
                        conn.rollback()
                        return False
                conn.execute(
                    "INSERT INTO session_events (caller_id, call_sid, event_type, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                    (cid, call_sid, event_type, json.dumps(payload), utc_now_iso()),
                )
                conn.execute(
                    "DELETE FROM session_events WHERE id NOT IN (SELECT id FROM session_events ORDER BY id DESC LIMIT 2000)"
                )
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    def record_interrupt_atomically(
        self,
        caller_phone: str,
        call_sid: str,
        active_line: int,
        delta_stress: int,
        history: list[dict[str, Any]],
        utterance: str,
        duration_ms: int,
        *,
        expected_generation: int,
        expected_history_version: int,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        trimmed = history[-24:]
        now = utc_now_iso()
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?",
                    (cid,),
                ).fetchone()
                if (
                    row is None
                    or int(row["session_generation"]) != expected_generation
                    or int(row["history_version"]) != expected_history_version
                ):
                    conn.rollback()
                    return None
                stress: dict[str, int] = json.loads(row["stress_json"])
                key = str(active_line)
                new_val = max(0, min(100, int(stress.get(key, 20)) + delta_stress))
                stress[key] = new_val
                cur = conn.execute(
                    """
                    UPDATE caller_sessions
                    SET barge_in_count = barge_in_count + 1,
                        stress_json = ?,
                        history_json = ?,
                        history_version = history_version + 1,
                        updated_at = ?
                    WHERE caller_id = ? AND session_generation = ? AND history_version = ?
                    """,
                    (
                        json.dumps(stress),
                        json.dumps(trimmed),
                        now,
                        cid,
                        expected_generation,
                        expected_history_version,
                    ),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    return None
                conn.execute(
                    "INSERT INTO session_events (caller_id, call_sid, event_type, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                    (
                        cid,
                        call_sid,
                        "interrupt",
                        json.dumps({"utteranceUntilInterrupt": utterance[:240], "durationUntilInterruptMs": duration_ms}),
                        now,
                    ),
                )
                updated = conn.execute(
                    f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?",
                    (cid,),
                ).fetchone()
                result = {"session": self._decode(updated), "new_stress": new_val}
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    def record_outbound_call(self, call_sid: str, target_phone: str) -> None:
        now_dt = datetime.now(timezone.utc)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO outbound_calls (call_sid, target_phone, date_utc, created_ts, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (call_sid, target_phone, now_dt.strftime("%Y-%m-%d"), now_dt.timestamp(), now_dt.isoformat(timespec="seconds")),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def reserve_outbound_slot(self, target_phone: str, max_daily: int, cooldown_sec: int) -> tuple[bool, str]:
        now_dt = datetime.now(timezone.utc)
        today = now_dt.strftime("%Y-%m-%d")
        now_ts = now_dt.timestamp()
        reservation_id = f"PENDING-{secrets.token_hex(6)}"
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                daily_count = int(
                    conn.execute("SELECT COUNT(*) FROM outbound_calls WHERE date_utc = ?", (today,)).fetchone()[0]
                )
                if daily_count >= max_daily:
                    conn.rollback()
                    return False, "daily_cap"
                last_row = conn.execute(
                    "SELECT MAX(created_ts) AS ts FROM outbound_calls WHERE target_phone = ?",
                    (target_phone,),
                ).fetchone()
                if last_row and last_row["ts"] is not None and (now_ts - float(last_row["ts"])) < cooldown_sec:
                    conn.rollback()
                    return False, "cooldown"
                conn.execute(
                    """
                    INSERT INTO outbound_calls (call_sid, target_phone, date_utc, created_ts, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (reservation_id, target_phone, today, now_ts, now_dt.isoformat(timespec="seconds")),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return True, reservation_id

    def finalize_outbound_slot(self, reservation_id: str, call_sid: str) -> None:
        if not call_sid:
            return
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("UPDATE outbound_calls SET call_sid = ? WHERE call_sid = ?", (call_sid, reservation_id))
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def release_outbound_slot(self, reservation_id: str) -> None:
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM outbound_calls WHERE call_sid = ?", (reservation_id,))
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def resolve_outbound_target(self, call_sid: str) -> str | None:
        with self._lock, closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT target_phone FROM outbound_calls WHERE call_sid = ?", (call_sid,)
            ).fetchone()
        return str(row["target_phone"]) if row else None

    def count_outbound_today(self) -> int:
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with self._lock, closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM outbound_calls WHERE date_utc = ?", (today,)
            ).fetchone()
        return int(row[0])

    def store_twiml_handshake(
        self,
        call_sid: str,
        from_phone: str,
        to_phone: str,
        direction: str,
        stir_verstat: str,
        token_hash: str,
        expires_at: int,
    ) -> None:
        now = utc_now_iso()
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO twiml_handshakes
                        (call_sid, from_phone, to_phone, direction, stir_verstat, token_hash, expires_at, consumed, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
                    """,
                    (call_sid, from_phone, to_phone, direction, stir_verstat, token_hash, int(expires_at), now),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def consume_twiml_handshake(self, call_sid: str, token_hash: str, now_ts: int) -> dict[str, Any] | None:
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM twiml_handshakes WHERE expires_at < ?", (int(now_ts) - 600,))
                cur = conn.execute(
                    """
                    UPDATE twiml_handshakes
                    SET consumed = 1
                    WHERE call_sid = ? AND token_hash = ? AND consumed = 0 AND expires_at >= ?
                    """,
                    (call_sid, token_hash, int(now_ts)),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    return None
                row = conn.execute(
                    "SELECT call_sid, from_phone, to_phone, direction, stir_verstat FROM twiml_handshakes WHERE call_sid = ?",
                    (call_sid,),
                ).fetchone()
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        if not row:
            return None
        return {
            "call_sid": str(row["call_sid"]),
            "from_phone": str(row["from_phone"]),
            "to_phone": str(row["to_phone"]),
            "direction": str(row["direction"]),
            "stir_verstat": str(row["stir_verstat"]),
        }

    def reserve_inbound_call(
        self, call_id: str, from_phone: str, max_daily: int = 120, cooldown_sec: int = 5
    ) -> tuple[bool, str]:
        now_dt = datetime.now(timezone.utc)
        today = now_dt.strftime("%Y-%m-%d")
        now_ts = now_dt.timestamp()
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM inbound_calls WHERE date_utc < ?", (today,))
                daily_count = int(
                    conn.execute("SELECT COUNT(*) FROM inbound_calls WHERE date_utc = ?", (today,)).fetchone()[0]
                )
                if daily_count >= max_daily:
                    conn.rollback()
                    return False, "daily_cap"
                if from_phone and cooldown_sec > 0:
                    last_row = conn.execute(
                        "SELECT MAX(created_ts) AS ts FROM inbound_calls WHERE from_phone = ?",
                        (from_phone,),
                    ).fetchone()
                    if last_row and last_row["ts"] is not None and (now_ts - float(last_row["ts"])) < cooldown_sec:
                        conn.rollback()
                        return False, "cooldown"
                conn.execute(
                    "INSERT OR REPLACE INTO inbound_calls (call_id, from_phone, date_utc, created_ts) VALUES (?, ?, ?, ?)",
                    (call_id, from_phone, today, now_ts),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return True, call_id

    def seconds_since_last_outbound(self, target_phone: str) -> float | None:
        now_ts = datetime.now(timezone.utc).timestamp()
        with self._lock, closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT MAX(created_ts) AS ts FROM outbound_calls WHERE target_phone = ?",
                (target_phone,),
            ).fetchone()
        if not row or row["ts"] is None:
            return None
        return max(0.0, now_ts - float(row["ts"]))
