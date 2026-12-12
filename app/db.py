"""SQLite persistence keyed by Caller ID so Switchboard Nine survives hang-ups and callbacks."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
import threading
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from weakref import WeakValueDictionary

from app.security import constant_time_equal, validate_call_sid
from app.story import CHARACTERS, CONTRADICTION_PREREQ_CLUES, LINE_CLUES, LINE_CONTRADICTIONS

# SQLite fences writes across processes. One in-process invalidation flag per live
# handset also fences streaming output without a database read for every token.
_writer_flags: WeakValueDictionary[tuple[str, str], threading.Event] = WeakValueDictionary()
_writer_lock = threading.Lock()

_SESSION_COLS = (
    "caller_id, active_line, remaining_seconds, clues_json, contradictions_json, "
    "stress_json, history_json, verdict_json, turn_count, barge_in_count, "
    "last_ttft_ms, last_call_sid, reset_token, session_generation, history_version, writer_epoch, updated_at"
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
        self._path_key = str(Path(db_path).resolve())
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
                    writer_epoch INTEGER NOT NULL DEFAULT 1,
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

                CREATE TABLE IF NOT EXISTS admitted_call_digests (
                    digest BLOB PRIMARY KEY
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS twiml_handshakes (
                    account_sid TEXT NOT NULL DEFAULT '',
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
            # Preserve replay protection when transient phone data is pruned.
            # Migrate grants and admissions still present on older installations.
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                if "account_sid" not in {r[1] for r in conn.execute("PRAGMA table_info(twiml_handshakes)")}:
                    conn.execute("ALTER TABLE twiml_handshakes ADD COLUMN account_sid TEXT NOT NULL DEFAULT ''")
                for old in conn.execute(
                    "SELECT call_sid FROM twiml_handshakes UNION SELECT call_id FROM inbound_calls "
                    "UNION SELECT last_call_sid FROM caller_sessions UNION SELECT call_sid FROM session_events"
                ):
                    if not validate_call_sid(old[0]):
                        continue
                    conn.execute("INSERT OR IGNORE INTO admitted_call_digests VALUES (?)",
                                 (hashlib.sha256(old[0].strip().encode("utf-8")).digest(),))
            for alter_sql in (
                "ALTER TABLE caller_sessions ADD COLUMN writer_epoch INTEGER NOT NULL DEFAULT 1",
                "ALTER TABLE caller_sessions ADD COLUMN reset_token TEXT NOT NULL DEFAULT ''",
                "ALTER TABLE caller_sessions ADD COLUMN session_generation INTEGER NOT NULL DEFAULT 1",
                "ALTER TABLE caller_sessions ADD COLUMN history_version INTEGER NOT NULL DEFAULT 0",
            ):
                try:
                    conn.execute(alter_sql)
                except sqlite3.OperationalError:
                    pass

    def _invalidate_writer(self, cid: str) -> None:
        # Called under BEGIN IMMEDIATE, before a takeover becomes visible.
        with _writer_lock:
            flag = _writer_flags.pop((self._path_key, cid), None)
            if flag is not None:
                flag.set()

    def watch_writer(self, cid: str, generation: int, epoch: int, flag: threading.Event) -> None:
        """Register only if the setup transaction still owns this case."""
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT 1 FROM caller_sessions WHERE caller_id=? AND session_generation=? AND writer_epoch=?",
                (cid, generation, epoch),
            ).fetchone()
            if row is None:
                flag.set()
            else:
                with _writer_lock:
                    _writer_flags[self._path_key, cid] = flag
            conn.commit()

    def release_writer(self, cid: str, generation: int, epoch: int) -> None:
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            changed = conn.execute(
                "UPDATE caller_sessions SET writer_epoch=writer_epoch+1 "
                "WHERE caller_id=? AND session_generation=? AND writer_epoch=?",
                (cid, generation, epoch),
            )
            if changed.rowcount:
                self._invalidate_writer(cid)
            conn.commit()

    def _writable_row(
        self, conn: sqlite3.Connection, cid: str, generation: int | None, epoch: int | None,
    ) -> sqlite3.Row | None:
        """Read and authorize under the same BEGIN IMMEDIATE as the mutation.

        Handsets always provide both guards. Unscoped repository calls remain
        available for trusted maintenance and for seeding historical cases.
        """
        if generation is None and epoch is None:
            row = self._get_or_create_in_tx(conn, cid)
        else:
            row = conn.execute(
                f"SELECT {_SESSION_COLS} FROM caller_sessions WHERE caller_id = ?", (cid,)
            ).fetchone()
        if (
            row is None
            or (generation is not None and row["session_generation"] != generation)
            or (epoch is not None and row["writer_epoch"] != epoch)
            or (row["remaining_seconds"] <= 0 and row["verdict_json"] is None)
        ):
            return None
        return row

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
                    evicted = conn.execute(
                        """
                        DELETE FROM caller_sessions
                        WHERE caller_id LIKE 'SIM-%'
                          AND caller_id NOT IN (
                              SELECT caller_id FROM caller_sessions
                              WHERE caller_id LIKE 'SIM-%' AND caller_id != ?
                              ORDER BY updated_at DESC, caller_id DESC
                              LIMIT 299
                          ) AND caller_id != ?
                        RETURNING caller_id
                        """,
                        (cid, cid),
                    ).fetchall()
                    for removed in evicted:
                        self._invalidate_writer(removed["caller_id"])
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
                if call_sid:
                    self._invalidate_writer(cid)
                    updates.append("last_call_sid = ?, writer_epoch = writer_epoch + 1")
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
            "writer_epoch": int(row["writer_epoch"]),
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
        *,
        expected_writer_epoch: int | None = None,
        ttft_ms: float | None = None,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        trimmed = history[-24:]
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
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
                        last_ttft_ms = COALESCE(?, last_ttft_ms),
                        history_version = history_version + 1, updated_at = ?
                    WHERE caller_id = ? AND session_generation = ? AND history_version = ?
                    """,
                    (
                        json.dumps(trimmed),
                        rem,
                        turns,
                        round(ttft_ms, 1) if ttft_ms is not None else None,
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
        *,
        expected_writer_epoch: int | None = None,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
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
        *,
        expected_writer_epoch: int | None = None,
        expected_line: int | None = None,
        enforce_policy: bool = False,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
                    conn.rollback()
                    return {"ok": False, "stale_generation": True, "clue_id": clue_id}
                if enforce_policy or expected_writer_epoch is not None or expected_line is not None:
                    line = row["active_line"]
                    if expected_line is not None and line != expected_line:
                        return {"ok": False, "error": "Active line changed"}
                    if clue_id not in LINE_CLUES.get(line, ()):
                        return {"ok": False, "error": "Clue not available on active line"}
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
        *,
        expected_writer_epoch: int | None = None,
        expected_line: int | None = None,
        enforce_policy: bool = False,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
                    conn.rollback()
                    return {
                        "ok": False,
                        "stale_generation": True,
                        "contradiction_id": contradiction_id,
                    }
                if enforce_policy or expected_writer_epoch is not None or expected_line is not None:
                    line = row["active_line"]
                    if expected_line is not None and line != expected_line:
                        return {"ok": False, "error": "Active line changed"}
                    if contradiction_id not in LINE_CONTRADICTIONS.get(line, ()):
                        return {"ok": False, "error": "Contradiction not available on active line"}
                    clues = {item["clue_id"] for item in json.loads(row["clues_json"])}
                    required = CONTRADICTION_PREREQ_CLUES[contradiction_id]
                    pressure = json.loads(row["stress_json"]).get(str(line), 0)
                    # X3 requires BOTH the key and permit, or pressure >= 55.
                    if not required.issubset(clues) and pressure < 55:
                        return {"ok": False, "error": "Contradiction requires all supporting evidence or higher pressure"}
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
        *,
        expected_writer_epoch: int | None = None,
        expected_line: int | None = None,
        enforce_policy: bool = False,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
                    conn.rollback()
                    return {"ok": False, "stale_generation": True, "line_number": line_number}
                if enforce_policy or expected_writer_epoch is not None or expected_line is not None:
                    line = row["active_line"]
                    if expected_line is not None and line != expected_line:
                        return {"ok": False, "error": "Active line changed"}
                    if line_number != line:
                        return {"ok": False, "error": "Pressure must apply to the active line"}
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
        self,
        caller_phone: str,
        expected_generation: int | None = None,
        *,
        expected_writer_epoch: int | None = None,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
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
        *,
        expected_writer_epoch: int | None = None,
    ) -> None:
        if ttft_ms is None:
            return
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "UPDATE caller_sessions SET last_ttft_ms = ?, updated_at = ? WHERE caller_id = ? "
                    "AND (? IS NULL OR session_generation = ?) AND (? IS NULL OR writer_epoch = ?) "
                    "AND (remaining_seconds > 0 OR verdict_json IS NOT NULL)",
                    (round(ttft_ms, 1), utc_now_iso(), cid, expected_generation, expected_generation,
                     expected_writer_epoch, expected_writer_epoch),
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
        *,
        expected_writer_epoch: int | None = None,
    ) -> None:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "UPDATE caller_sessions SET verdict_json = ?, updated_at = ? WHERE caller_id = ? "
                    "AND (? IS NULL OR session_generation = ?) AND (? IS NULL OR writer_epoch = ?) "
                    "AND (remaining_seconds > 0 OR verdict_json IS NOT NULL)",
                    (json.dumps(verdict), utc_now_iso(), cid, expected_generation, expected_generation,
                     expected_writer_epoch, expected_writer_epoch),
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
        *,
        expected_writer_epoch: int | None = None,
    ) -> bool:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
                    conn.rollback()
                    return False
                target_gen = row["session_generation"]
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
        *,
        expected_writer_epoch: int | None = None,
    ) -> dict[str, Any]:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if row is None:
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
                    self._invalidate_writer(cid)
                    conn.execute(
                        "UPDATE caller_sessions SET last_call_sid = ?, writer_epoch = writer_epoch + 1, updated_at = ? WHERE caller_id = ? AND session_generation = ?",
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
                self._invalidate_writer(cid)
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
                self._invalidate_writer(cid)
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

    @staticmethod
    def _insert_event(
        conn: sqlite3.Connection, cid: str, call_sid: str, event_type: str, payload: dict[str, Any],
    ) -> None:
        conn.execute(
            "INSERT INTO session_events (caller_id, call_sid, event_type, payload_json, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (cid, call_sid, event_type, json.dumps(payload), utc_now_iso()),
        )
        conn.execute(
            "DELETE FROM session_events WHERE id <= "
            "(SELECT id FROM session_events ORDER BY id DESC LIMIT 1 OFFSET 2000)"
        )

    def log_event(
        self,
        caller_phone: str,
        call_sid: str,
        event_type: str,
        payload: dict[str, Any],
        expected_generation: int | None = None,
        *,
        expected_writer_epoch: int | None = None,
    ) -> bool:
        cid = normalize_caller_id(caller_phone)
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if expected_generation is not None or expected_writer_epoch is not None:
                    row = conn.execute(
                        "SELECT session_generation, writer_epoch, last_call_sid FROM caller_sessions WHERE caller_id = ?",
                        (cid,),
                    ).fetchone()
                    if (
                        row is None
                        or (expected_generation is not None and row["session_generation"] != expected_generation)
                        or (expected_writer_epoch is not None and row["writer_epoch"] != expected_writer_epoch)
                        or (row["last_call_sid"] and row["last_call_sid"] != call_sid)
                    ):
                        conn.rollback()
                        return False
                self._insert_event(conn, cid, call_sid, event_type, payload)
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
        expected_writer_epoch: int | None = None,
    ) -> dict[str, Any] | None:
        cid = normalize_caller_id(caller_phone)
        trimmed = history[-24:]
        now = utc_now_iso()
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._writable_row(conn, cid, expected_generation, expected_writer_epoch)
                if (
                    row is None
                    or (row["last_call_sid"] and row["last_call_sid"] != call_sid)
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
                self._insert_event(
                    conn, cid, call_sid, "interrupt",
                    {"utteranceUntilInterrupt": utterance[:240], "durationUntilInterruptMs": duration_ms},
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

    def admit_call(
        self, call_sid: str, from_phone: str, to_phone: str, direction: str,
        stir_verstat: str, token_hash: str, now_ts: int, *, max_daily: int = 120,
        cooldown_sec: int = 5, account_sid: str = "",
    ) -> int | None:
        """Reserve one slot per SID. Retries only recover the original unused grant."""
        now = datetime.fromtimestamp(now_ts, timezone.utc)
        today = now.date().isoformat()
        expires = now_ts + 300
        binding = (from_phone, to_phone, direction, stir_verstat, account_sid)
        with self._lock, closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            # Keep spent and expired grants for at least a full day.
            conn.execute("DELETE FROM twiml_handshakes WHERE expires_at < ?", (now_ts - 86400,))
            old = conn.execute(
                "SELECT from_phone,to_phone,direction,stir_verstat,account_sid,expires_at,consumed "
                "FROM twiml_handshakes WHERE call_sid = ?", (call_sid,),
            ).fetchone()
            if old:
                if tuple(old[:5]) != binding or old["consumed"] or old["expires_at"] < now_ts:
                    return None
                return int(old["expires_at"])
            conn.execute("DELETE FROM inbound_calls WHERE date_utc < ? AND created_ts < ?",
                         (today, now_ts - cooldown_sec))
            if conn.execute("SELECT COUNT(*) FROM inbound_calls WHERE date_utc=?", (today,)).fetchone()[0] >= max_daily:
                return None
            if direction.startswith("inbound") and from_phone and conn.execute(
                "SELECT 1 FROM inbound_calls WHERE from_phone=? AND created_ts>?",
                (from_phone, now_ts - cooldown_sec),
            ).fetchone():
                return None
            if conn.execute("SELECT 1 FROM inbound_calls WHERE call_id=?", (call_sid,)).fetchone():
                return None
            if not conn.execute(
                "INSERT OR IGNORE INTO admitted_call_digests VALUES (?)",
                (hashlib.sha256(call_sid.encode("utf-8")).digest(),),
            ).rowcount:
                return None
            conn.execute("INSERT INTO inbound_calls (call_id,from_phone,date_utc,created_ts) VALUES (?,?,?,?)",
                         (call_sid, from_phone, today, now_ts))
            conn.execute(
                "INSERT INTO twiml_handshakes "
                "(call_sid,from_phone,to_phone,direction,stir_verstat,account_sid,token_hash,expires_at,consumed,created_at) "
                "VALUES (?,?,?,?,?,?,?,?,0,?)",
                (call_sid, *binding, token_hash, expires, now.isoformat(timespec="seconds")),
            )
            return expires

    def consume_twiml_handshake(self, call_sid: str, token_hash: str, now_ts: int) -> dict[str, Any] | None:
        with self._lock, closing(self._connect()) as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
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
                    "SELECT call_sid, from_phone, to_phone, direction, stir_verstat, account_sid FROM twiml_handshakes WHERE call_sid = ?",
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
            "account_sid": str(row["account_sid"]),
        }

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
