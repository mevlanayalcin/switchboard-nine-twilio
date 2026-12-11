"""Deterministic 8kHz mono PCM WAV synthesizer for 1989 analog switchboard sound effects."""

from __future__ import annotations

import math
import struct
import wave
from pathlib import Path

SAMPLE_RATE = 8000


def _write_wav(path: Path, samples: list[int]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(SAMPLE_RATE)
        frames = b"".join(struct.pack("<h", max(-32767, min(32767, s))) for s in samples)
        wf.writeframes(frames)


def ensure_audio_assets(audio_dir: Path) -> None:
    """Create `patch-click.wav`, `line-ring.wav`, and `alarm-pulse.wav` if absent."""
    patch_path = audio_dir / "patch-click.wav"
    if not patch_path.exists():
        samples: list[int] = []
        n = int(0.32 * SAMPLE_RATE)
        for i in range(n):
            t = i / SAMPLE_RATE
            click = math.exp(-t * 48.0) * math.sin(2 * math.pi * 1150 * t) * 18000
            thump = math.exp(-t * 22.0) * math.sin(2 * math.pi * 165 * t) * 14000
            hum = math.sin(2 * math.pi * 60 * t) * 500
            samples.append(int(click + thump + hum))
        _write_wav(patch_path, samples)

    ring_path = audio_dir / "line-ring.wav"
    if not ring_path.exists():
        samples = []
        n = int(0.65 * SAMPLE_RATE)
        for i in range(n):
            t = i / SAMPLE_RATE
            env = 1.0 if (t < 0.25 or 0.36 < t < 0.61) else 0.0
            sig = (math.sin(2 * math.pi * 440 * t) + math.sin(2 * math.pi * 480 * t)) * 0.5
            samples.append(int(env * sig * 12000))
        _write_wav(ring_path, samples)

    alarm_path = audio_dir / "alarm-pulse.wav"
    if not alarm_path.exists():
        samples = []
        n = int(0.55 * SAMPLE_RATE)
        for i in range(n):
            t = i / SAMPLE_RATE
            env = 1.0 if (t < 0.22 or 0.30 < t < 0.52) else 0.0
            freq = 920 if t < 0.26 else 740
            samples.append(int(env * math.sin(2 * math.pi * freq * t) * 13000))
        _write_wav(alarm_path, samples)
