"""Live Vertex AI streaming + evidence tool smoke test for Switchboard Nine."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from app.config import Settings
from app.db import MysteryDB
from app.llm import VertexStreamingClient
from app.tools import TOOL_DECLARATIONS, MysteryToolExecutor

ADC_PATH = os.environ.get("VERTEX_ADC_PRIMARY", "").strip()
ADC_FALLBACK = os.environ.get("VERTEX_ADC_FALLBACK", "").strip()
PROJECT_ID = (
    os.environ.get("VERTEX_PROJECT_PRIMARY", "").strip()
    or os.environ.get("GOOGLE_CLOUD_PROJECT", "").strip()
)
PROJECT_FALLBACK = os.environ.get("VERTEX_PROJECT_FALLBACK", "").strip()
REQUIRE_LIVE = os.environ.get("REQUIRE_LIVE_VERTEX", "").strip().lower() in {"1", "true", "yes"}


@pytest.mark.skipif(
    not REQUIRE_LIVE and (not ADC_PATH or not Path(ADC_PATH).exists()),
    reason="VERTEX_ADC_PRIMARY not set or missing in environment",
)
async def test_live_vertex_mystery_turn(tmp_path: Path) -> None:
    assert ADC_PATH and Path(ADC_PATH).exists(), "VERTEX_ADC_PRIMARY must exist when REQUIRE_LIVE_VERTEX=1"
    cfg = Settings(
        db_path=str(tmp_path / "live_sb.db"),
        vertex_adc_primary=ADC_PATH,
        vertex_adc_fallback=ADC_FALLBACK,
        vertex_project_primary=PROJECT_ID,
        vertex_project_fallback=PROJECT_FALLBACK,
    )
    db = MysteryDB(cfg.db_path)
    db.get_or_create_session("+15550198888")
    db.set_active_line("+15550198888", 3)
    llm = VertexStreamingClient(
        adc_primary=cfg.vertex_adc_primary,
        adc_fallback=cfg.vertex_adc_fallback,
        project_primary=cfg.vertex_project_primary or cfg.google_cloud_project,
        project_fallback=cfg.vertex_project_fallback,
    )
    await llm.warmup()
    executor = MysteryToolExecutor(db=db)
    tools_called: list[str] = []

    async def _run_tool(name: str, args: dict):
        tools_called.append(name)
        return await executor.execute(name, args, "+15550198888")

    start = time.perf_counter()
    parts: list[str] = []
    ttft_ms = None
    async for ev in llm.stream_turn(
        system_prompt=(
            "You are June Park, archivist on Line 3 during the 1989 blackout. "
            "Confirm clue C1 (Relay 4 opened 3 seconds before lightning) using reveal_clue and reply in 2 crisp plain-text sentences."
        ),
        contents=[{"role": "user", "parts": [{"text": "June, did Relay 4 open before or after the storm surge?"}]}],
        tool_declarations=TOOL_DECLARATIONS,
        tool_runner=_run_tool,
    ):
        if ev.kind == "text":
            if ttft_ms is None:
                ttft_ms = (time.perf_counter() - start) * 1000.0
            parts.append(ev.text)

    await llm.close()
    text = "".join(parts)
    assert text.strip() != ""
    assert "*" not in text and "#" not in text
    assert ttft_ms is not None and ttft_ms < 12000.0
    sess = db.get_session("+15550198888")
    assert sess is not None and any(c["clue_id"] == "C1" for c in sess["clues"])
