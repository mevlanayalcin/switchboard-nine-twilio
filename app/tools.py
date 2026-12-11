"""Deterministic Switchboard Nine mystery tools exposed to Gemini function calling."""

from __future__ import annotations

import asyncio
import math
from typing import Any, Awaitable, Callable

from app.db import MysteryDB
from app.story import (
    CHARACTERS,
    CLUES,
    CONTRADICTION_PREREQ_CLUES,
    CONTRADICTIONS,
    LINE_CLUES,
    LINE_CONTRADICTIONS,
    evaluate_verdict,
)

TOOL_DECLARATIONS: list[dict[str, Any]] = [
    {
        "name": "reveal_clue",
        "description": "Unlock a canonical mystery clue (C1 through C8) when the suspect reveals or confirms a key fact.",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "clue_id": {"type": "STRING", "description": "Clue code: C1, C2, C3, C4, C5, C6, C7, or C8."},
                "discovery_note": {"type": "STRING", "description": "Brief summary of how the caller uncovered this clue."},
            },
            "required": ["clue_id", "discovery_note"],
        },
    },
    {
        "name": "log_contradiction",
        "description": "Record a cross-line contradiction (X1, X2, or X3) when the caller confronts a suspect with conflicting evidence.",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "contradiction_id": {"type": "STRING", "description": "Contradiction code: X1, X2, or X3."},
                "summary": {"type": "STRING", "description": "Short note describing the exposed lie or timeline gap."},
            },
            "required": ["contradiction_id", "summary"],
        },
    },
    {
        "name": "adjust_suspect_stress",
        "description": "Adjust the stress level (-30 to +30) of line 1 (Mara), line 2 (Hal), or line 3 (June).",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "line_number": {"type": "INTEGER", "description": "Suspect extension: 1, 2, or 3."},
                "delta": {"type": "INTEGER", "description": "Positive for pressure, negative to calm down."},
                "reason": {"type": "STRING", "description": "Why suspect composure shifted."},
            },
            "required": ["line_number", "delta", "reason"],
        },
    },
    {
        "name": "switch_extension",
        "description": "Patch the caller directly to another switchboard line (1=Mara, 2=Hal, 3=June) when the caller asks verbally to talk to them.",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "target_line": {"type": "INTEGER", "description": "Destination extension: 1, 2, or 3."},
            },
            "required": ["target_line"],
        },
    },
    {
        "name": "submit_final_verdict",
        "description": "Record the caller's final lockout accusation against line 1, 2, or 3 and compute the deterministic case grade.",
        "parameters": {
            "type": "OBJECT",
            "properties": {
                "accused_line": {"type": "INTEGER", "description": "Accused extension line: 1, 2, or 3."},
                "reasoning": {"type": "STRING", "description": "Caller's stated reasoning for locking out that person."},
            },
            "required": ["accused_line", "reasoning"],
        },
    },
]


_SB_TOOL_HUD_SCHEMA: dict[str, str] = {
    "ok": "bool",
    "already_known": "bool",
    "already_submitted": "bool",
    "stale_generation": "bool",
    "clue_id": "str:16",
    "contradiction_id": "str:16",
    "title": "str:120",
    "line_number": "int",
    "stress": "int",
    "switched_to": "int",
    "character": "str:64",
    "switched_voice": "bool",
    "total_clues": "int",
    "total_contradictions": "int",
    "solved": "bool",
    "grade": "str:40",
    "accused_line": "int",
}


def _safe_utf8_str(val: Any, default: str = "", max_len: int = 160) -> str:
    if val is None:
        return default
    out = str(val).strip()[:max_len] or default
    try:
        out.encode("utf-8")
        return out
    except UnicodeEncodeError:
        return default


def sanitize_tool_hud_result(name: str, result: dict[str, Any]) -> dict[str, Any]:
    """Allowlist safe field-typed scalar operational telemetry fields before broadcasting tool events to HUD."""
    if not isinstance(result, dict):
        return {}
    safe: dict[str, Any] = {}
    for k, spec in _SB_TOOL_HUD_SCHEMA.items():
        if k not in result:
            continue
        v = result[k]
        if spec == "bool":
            if isinstance(v, bool):
                safe[k] = v
        elif spec == "int":
            if isinstance(v, int) and not isinstance(v, bool):
                safe[k] = v
        elif spec.startswith("str:"):
            max_len = int(spec.split(":", 1)[1])
            if isinstance(v, str):
                try:
                    v.encode("utf-8")
                except UnicodeEncodeError:
                    continue
                safe[k] = v[:max_len]
    return safe


class MysteryToolExecutor:
    """Executes Switchboard Nine mystery tools against SQLite state and triggers live voice swaps."""

    def __init__(
        self,
        db: MysteryDB,
        on_switch_line: Callable[[int], Awaitable[bool | None]] | None = None,
        on_state_change: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> None:
        self.db = db
        self.on_switch_line = on_switch_line
        self.on_state_change = on_state_change

    async def execute(
        self,
        name: str,
        args: dict[str, Any],
        caller_phone: str,
        expected_generation: int | None = None,
        *,
        active_line: int | None = None,
    ) -> dict[str, Any]:
        if name == "reveal_clue":
            cid = _safe_utf8_str(args.get("clue_id"), "", 16).upper()
            if cid not in CLUES:
                return {"ok": False, "error": f"Unknown clue_id {cid}"}
            sess = await asyncio.to_thread(self.db.get_session, caller_phone)
            if expected_generation is not None and (sess is None or int(sess["session_generation"]) != expected_generation):
                return {"ok": False, "stale_generation": True, "error": "Session was reset; stale reveal rejected."}
            line = active_line if active_line is not None else (int(sess["active_line"]) if sess else 1)
            if cid not in LINE_CLUES.get(line, frozenset()):
                return {"ok": False, "error": "Clue not available on active line"}
            note = _safe_utf8_str(args.get("discovery_note"), CLUES[cid]["fact"], 300)
            result = await asyncio.to_thread(
                self.db.reveal_clue,
                caller_phone,
                cid,
                note,
                expected_generation=expected_generation,
            )
            if result.get("ok"):
                result["title"] = CLUES[cid]["title"]
                result["fact"] = CLUES[cid]["fact"]
        elif name == "log_contradiction":
            xid = _safe_utf8_str(args.get("contradiction_id"), "", 16).upper()
            if xid not in CONTRADICTIONS:
                return {"ok": False, "error": f"Unknown contradiction_id {xid}"}
            sess = await asyncio.to_thread(self.db.get_session, caller_phone)
            if expected_generation is not None and (sess is None or int(sess["session_generation"]) != expected_generation):
                return {"ok": False, "stale_generation": True, "error": "Session was reset; stale contradiction rejected."}
            line = active_line if active_line is not None else (int(sess["active_line"]) if sess else 1)
            if xid not in LINE_CONTRADICTIONS.get(line, frozenset()):
                return {"ok": False, "error": "Contradiction not available on active line"}
            discovered = {
                c.get("clue_id")
                for c in (sess.get("clues") if sess and isinstance(sess.get("clues"), list) else [])
                if isinstance(c, dict)
            }
            prereqs = CONTRADICTION_PREREQ_CLUES.get(xid, frozenset())
            stress_val = int((sess.get("stress") or {}).get(str(line), 0)) if sess else 0
            if not ((discovered & prereqs) or stress_val >= 55):
                return {"ok": False, "error": "Contradiction requires supporting evidence or higher pressure"}
            summary = _safe_utf8_str(args.get("summary"), CONTRADICTIONS[xid]["summary"], 300)
            result = await asyncio.to_thread(
                self.db.log_contradiction,
                caller_phone,
                xid,
                summary,
                expected_generation=expected_generation,
            )
            if result.get("ok"):
                result["title"] = CONTRADICTIONS[xid]["title"]
        elif name == "adjust_suspect_stress":
            raw_line = args.get("line_number")
            raw_delta = args.get("delta")
            if isinstance(raw_line, bool) or not isinstance(raw_line, int) or raw_line not in CHARACTERS:
                return {"ok": False, "error": "Invalid line_number (must be integer 1-3)."}
            if isinstance(raw_delta, bool) or not isinstance(raw_delta, int) or not (-35 <= raw_delta <= 35):
                return {"ok": False, "error": "delta must be integer between -35 and 35."}
            result = await asyncio.to_thread(
                self.db.adjust_stress,
                caller_phone,
                raw_line,
                raw_delta,
                expected_generation=expected_generation,
            )
            if result.get("ok"):
                result["character"] = CHARACTERS[raw_line].name
        elif name == "switch_extension":
            raw_target = args.get("target_line")
            if isinstance(raw_target, bool) or not isinstance(raw_target, int) or raw_target not in CHARACTERS:
                return {"ok": False, "error": "Invalid target_line (must be integer 1-3)."}
            switched = True
            if self.on_switch_line is not None:
                res_sw = await self.on_switch_line(raw_target)
                if res_sw is False:
                    switched = False
            if not switched:
                result = {
                    "ok": False,
                    "stale_generation": True,
                    "switched_voice": False,
                    "error": "Session was reset; extension switch rejected.",
                }
            else:
                result = {
                    "ok": True,
                    "switched_to": raw_target,
                    "character": CHARACTERS[raw_target].name,
                    "switched_voice": True,
                }
        elif name == "submit_final_verdict":
            raw_accused = args.get("accused_line")
            if isinstance(raw_accused, bool) or not isinstance(raw_accused, int) or raw_accused not in CHARACTERS:
                return {"ok": False, "error": "accused_line must be integer 1, 2, or 3."}
            result = await asyncio.to_thread(
                self.db.evaluate_and_save_verdict_once,
                caller_phone,
                raw_accused,
                _safe_utf8_str(args.get("reasoning"), "", 500),
                evaluate_verdict,
                expected_generation=expected_generation,
            )
        else:
            result = {"ok": False, "error": f"Unknown tool: {name}"}

        if self.on_state_change is not None and not result.get("stale_generation"):
            await self.on_state_change({"tool": name, "result": sanitize_tool_hud_result(name, result)})
        return result
