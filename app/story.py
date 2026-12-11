"""Canonical 1989 blackout mystery bible, characters, voices, clues, and grading."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class CharacterLine:
    """Voice persona, ElevenLabs ID, STT hints, and interrogation guidance for a line."""

    line: int
    name: str
    role: str
    voice: str
    tts_provider: str
    speech_model: str
    hints: str
    default_stress: int
    greeting: str
    alibi_and_secrets: str


CHARACTERS: dict[int, CharacterLine] = {
    1: CharacterLine(
        line=1,
        name="Mara Vance",
        role="Chief Grid Dispatcher",
        voice="21m00Tcm4TlvDq8ikWAM-v4_turbo",
        tts_provider="ElevenLabs",
        speech_model="nova-3-general",
        hints="Mara Vance,Relay 4,Permit 89-41,brass key,cabinet,lightning,substation",
        default_stress=25,
        greeting="Line one, Mara Vance, Grid Control. Half the county is dark. Tell me what you are seeing out there.",
        alibi_and_secrets=(
            "You run the main control desk. At 23:41:12 Relay 4 tripped and plunged Sector 9 into blackout. "
            "If asked nicely, you insist lightning tripped the breaker automatically, and insist your brass cabinet key "
            "#4B never left the board. Under pressure or if confronted with Permit 89-41 or Relay timing (clue C1/C2/C6), "
            "you admit you signed Permit 89-41 blank at 22:55 without checking who took key #4B from the empty pegboard."
        ),
    ),
    2: CharacterLine(
        line=2,
        name="Hal Okafor",
        role="Substation 9 Field Engineer",
        voice="UgBBYS2sOqTuMpoF3BR0-v4_turbo",
        tts_provider="ElevenLabs",
        speech_model="nova-3-general",
        hints="Hal Okafor,Bay B,brass key,shunt,Transformer 2,bootprints,rain",
        default_stress=35,
        greeting="Line two, Hal Okafor. Static is terrible out by Substation Nine. Make it quick, I am freezing in the rain.",
        alibi_and_secrets=(
            "You are the actual saboteur, though you initially lie convincingly. You claim you have been locked outside "
            "Substation 9 Bay B in the pouring rain since 23:30 waiting for remote clearance. "
            "Truth: you grabbed Mara's duplicate brass key #4B using blank Permit 89-41, entered Bay B at 23:39:04, "
            "left oily bootprints, manually tripped Relay 4 at 23:41:09 to hide an illegal copper bypass shunt on Transformer 2, "
            "and placed an off-grid call at 23:44 to dump capacitor evidence. Deflect until confronted with specific contradictions "
            "(Bay B entry, oily bootprints, key #4B, or Transformer 2 shunt); if stress reaches 75+, crack defensively and reveal clues."
        ),
    ),
    3: CharacterLine(
        line=3,
        name="June Park",
        role="Night-Watch Telemetry Archivist",
        voice="Fahco4VZzobUeiPqni1S-v4_turbo",
        tts_provider="ElevenLabs",
        speech_model="nova-3-general",
        hints="June Park,strip chart,magnetic tape,23:39,23:41,capacitor dump,Bay B",
        default_stress=15,
        greeting="Line three, telemetry archive, June Park speaking. The reel-to-reel tape survived the surge. What timestamp do you need?",
        alibi_and_secrets=(
            "You sit in the subterranean archive watching the mechanical pen strip chart and magnetic door log. "
            "You are truthful and observant when treated calmly, but clam up with short replies if yelled at or interrupted aggressively (stress >= 70). "
            "You hold hard timestamps: (C1) Relay 4 manual trip occurred at 23:41:09 — three seconds before any lightning surge at 23:41:12; "
            "(C3) Bay B door contact sensor opened via physical brass key #4B at 23:39:04; "
            "(C7) thermal trace proves arcing started inside Transformer 2 cabinet; "
            "(C8) an outgoing switchboard extension from Bay B ordered an emergency capacitor bank purge at 23:44."
        ),
    ),
}

CLUES: dict[str, dict[str, str]] = {
    "C1": {"title": "Pre-Surge Manual Trip", "fact": "Relay 4 opened at 23:41:09 — 3 seconds before lightning struck feeder 9."},
    "C2": {"title": "Missing Brass Key #4B", "fact": "Cabinet key #4B vanished from Mara's dispatch pegboard after 22:50."},
    "C3": {"title": "Bay B Door Contact Log", "fact": "Mechanical key #4B unlocked Bay B at 23:39:04, nine minutes after Hal claimed lock-out."},
    "C4": {"title": "Oily Interior Bootprints", "fact": "Transformer-oil footprints lead straight from Bay B door to Relay 4 handle."},
    "C5": {"title": "Copper Bypass Shunt", "fact": "An unauthorized copper shunt bridged Transformer 2 metering coils."},
    "C6": {"title": "Blank Permit #89-41", "fact": "Mara signed Permit #89-41 at 22:55 leaving the technician bay field empty."},
    "C7": {"title": "Internal Cabinet Arc", "fact": "Strip chart thermal peak rose inside the breaker cabinet, not overhead lines."},
    "C8": {"title": "23:44 Capacitor Purge Call", "fact": "Hal called from Bay B phone at 23:44 to flush substation capacitor oil."},
}

CONTRADICTIONS: dict[str, dict[str, str]] = {
    "X1": {"title": "Rain Alibi Broken", "summary": "Hal claims he was locked outside since 23:30, but Bay B opened via physical key at 23:39:04."},
    "X2": {"title": "Lightning Claim Broken", "summary": "Mara blames lightning, yet Relay 4 manually tripped 3 seconds prior to the surge."},
    "X3": {"title": "Key Denial Broken", "summary": "Hal denies holding cabinet key #4B despite missing pegboard key and Permit #89-41."},
}

LINE_CLUES: dict[int, frozenset[str]] = {
    1: frozenset({"C2", "C6"}),
    2: frozenset({"C3", "C4", "C5"}),
    3: frozenset({"C1", "C3", "C7", "C8"}),
}

LINE_CONTRADICTIONS: dict[int, frozenset[str]] = {
    1: frozenset({"X2"}),
    2: frozenset({"X1", "X3"}),
    3: frozenset(),
}

CONTRADICTION_PREREQ_CLUES: dict[str, frozenset[str]] = {
    "X1": frozenset({"C3"}),
    "X2": frozenset({"C1"}),
    "X3": frozenset({"C2", "C6"}),
}


def character_clue_catalog(line: int) -> tuple[str, str]:
    """Return formatted clue and contradiction catalogs scoped strictly to one extension line."""
    allowed_clues = LINE_CLUES.get(line, frozenset())
    allowed_contras = LINE_CONTRADICTIONS.get(line, frozenset())
    clue_str = " | ".join(
        f"{cid}: {CLUES[cid]['title']} ({CLUES[cid]['fact']})"
        for cid in sorted(allowed_clues)
        if cid in CLUES
    ) or "none on this line"
    contra_str = " | ".join(
        f"{xid}: {CONTRADICTIONS[xid]['title']} ({CONTRADICTIONS[xid]['summary']})"
        for xid in sorted(allowed_contras)
        if xid in CONTRADICTIONS
    ) or "none on this line"
    return clue_str, contra_str


def evaluate_verdict(accused_line: int, reasoning: str, discovered_clues: list[str], discovered_contradictions: list[str]) -> dict[str, Any]:
    """Deterministically grade the caller's final lockout accusation."""
    clue_score = len(set(discovered_clues))
    contra_score = len(set(discovered_contradictions))
    if accused_line != 2:
        suspect = CHARACTERS.get(accused_line)
        suspect_name = suspect.name if suspect else f"Line {accused_line}"
        return {
            "solved": False,
            "grade": "FALSE_ACCUSATION",
            "accused_line": accused_line,
            "true_saboteur": "Hal Okafor (Line 2)",
            "narrative": (
                f"Wrong lockout order. {suspect_name} was cleared after the grid logs surfaced. "
                f"Hal Okafor slipped out of Bay B before dawn with the Transformer 2 shunt."
            ),
        }

    total_evidence = clue_score + contra_score * 2
    if total_evidence >= 6:
        grade = "S_MASTER_DETECTIVE"
    elif total_evidence >= 3:
        grade = "A_CASE_CLOSED"
    else:
        grade = "B_LUCKY_HUNCH"

    return {
        "solved": True,
        "grade": grade,
        "accused_line": 2,
        "true_saboteur": "Hal Okafor (Line 2)",
        "clues_found": clue_score,
        "contradictions_found": contra_score,
        "narrative": (
            f"Lockout order confirmed on Line 2 Hal Okafor ({grade}). "
            f"Equipped with {clue_score} clues and {contra_score} verified contradictions, dispatch sealed Bay B "
            f"and recovered the illegal Transformer 2 bypass shunt before dawn."
        ),
    }
