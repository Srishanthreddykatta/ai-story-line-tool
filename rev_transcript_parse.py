"""
Parse Rev.ai monologue+elements JSON into compact sentence-level segments.

Copied from istv-premiere-pro-plugin backend for a standalone batch runner.
"""

from __future__ import annotations

import os
from typing import Any

_DEFAULT_PAUSE = 0.85
_DEFAULT_MAX_DURATION = 25.0

PAUSE_FLUSH_SECONDS = float(os.getenv("REV_PAUSE_SENTENCE_GAP_SEC", str(_DEFAULT_PAUSE)))
MAX_SENTENCE_DURATION_SEC = float(os.getenv("REV_MAX_SENTENCE_DURATION_SEC", str(_DEFAULT_MAX_DURATION)))


def _mk_segment(text: str, start: float | None, end: float | None, speaker: int | None) -> dict[str, Any] | None:
    t = (text or "").strip()
    if not t or start is None or end is None:
        return None
    sp = int(speaker) if speaker is not None else 0
    start_f, end_f = float(start), float(end)
    return {
        "text": t,
        "start": start_f,
        "end": end_f,
        "start_ts": start_f,
        "end_ts": end_f,
        "speaker": sp,
        "speaker_name": f"Speaker {sp}",
    }


def parse_rev_raw_transcript(raw: dict[str, Any]) -> dict[str, Any]:
    sentences_out: list[dict[str, Any]] = []
    current: dict[str, Any] = {
        "text": "",
        "speaker": None,
        "start": None,
        "end": None,
    }

    def flush():
        seg = _mk_segment(
            current["text"],
            current["start"],
            current["end"],
            current["speaker"],
        )
        if seg:
            sentences_out.append(seg)
        current["text"] = ""
        current["speaker"] = None
        current["start"] = None
        current["end"] = None

    for monologue in raw.get("monologues", []):
        speaker = monologue.get("speaker", 0)
        for element in monologue.get("elements", []):
            el_type = element.get("type")
            if el_type == "text":
                ts = element.get("ts", 0)
                end_ts = element.get("end_ts", 0)
                val = element.get("value", "")

                if current["text"].strip() and current["end"] is not None and current["start"] is not None:
                    gap = float(ts) - float(current["end"])
                    dur = float(current["end"]) - float(current["start"])
                    if gap > PAUSE_FLUSH_SECONDS or dur > MAX_SENTENCE_DURATION_SEC:
                        flush()

                if current["start"] is None:
                    current["start"] = ts
                    current["speaker"] = speaker

                current["text"] += val
                current["end"] = end_ts

            elif el_type == "punct":
                current["text"] += element.get("value", "")
                if element.get("value") in (".", "!", "?"):
                    flush()

    flush()

    seen: set[int] = set()
    speakers: list[dict[str, Any]] = []
    for s in sentences_out:
        sid = int(s["speaker"])
        if sid not in seen:
            seen.add(sid)
            speakers.append({"id": sid, "name": f"Speaker {sid}"})

    duration = max((s["end"] for s in sentences_out), default=0.0)
    word_count = sum(len(s["text"].split()) for s in sentences_out)

    return {
        "sentences": sentences_out,
        "speakers": speakers,
        "duration": float(duration),
        "word_count": word_count,
    }
