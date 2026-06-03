"""
Two-step Claude pipeline: transcript + prompts/first.txt → file; that output + prompts/second.txt → file + .xlsx

Outputs in output_cutsheets/ (same stem as transcript JSON):
  {stem}_after_first_prompt.txt   — output after prompts/first.txt + transcript.
  {stem}_after_second_prompt.txt — output after prompts/second.txt + first-prompt output.

Also output_excel/{stem}.xlsx when the second response contains parseable table JSON.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from collections.abc import Callable
from pathlib import Path

import anthropic
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env", override=True)

log = logging.getLogger("claude_pipeline")

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_FIRST = SCRIPT_DIR / "prompts" / "first.txt"
DEFAULT_SECOND = SCRIPT_DIR / "prompts" / "second.txt"
TRANSCRIPTS_DIR = SCRIPT_DIR / "output_transcripts"
OUT_TEXT = SCRIPT_DIR / "output_cutsheets"
OUT_XLSX = SCRIPT_DIR / "output_excel"


class ClaudeStopped(Exception):
    pass


def _split_prompt_at_placeholder(prompt: str, placeholder: str, injected: str) -> tuple[str, str]:
    """(system_or_prefix, user_message). If placeholder missing, prompt is system, user is injected only."""
    if placeholder in prompt:
        idx = prompt.index(placeholder)
        before = prompt[:idx].rstrip()
        after = prompt[idx + len(placeholder) :].strip()
        user = injected.strip()
        if after:
            user = f"{user}\n\n{after}"
        return before, user
    return prompt.strip(), injected.strip()


def transcript_blob_from_json(data: dict) -> str:
    """Readable transcript for Claude (sentence-level, compact)."""
    lines = []
    segments = data.get("transcript") or data.get("sentences") or []
    for seg in segments:
        if isinstance(seg, dict):
            sp = seg.get("speaker", 0)
            t = (seg.get("text") or "").strip()
            st = seg.get("start_ts", seg.get("start"))
            en = seg.get("end_ts", seg.get("end"))
            if t:
                lines.append(f"[{st} – {en}] Speaker {sp}: {t}")
        elif isinstance(seg, str) and seg.strip():
            lines.append(seg.strip())
    return "\n".join(lines)


def _anthropic_blocks(system_text: str) -> list:
    if not system_text.strip():
        return []
    return [{"type": "text", "text": system_text, "cache_control": {"type": "ephemeral"}}]


async def _call_claude(
    client: anthropic.AsyncAnthropic,
    model: str,
    system_text: str,
    user_text: str,
    stop_event: asyncio.Event,
) -> str:
    """Anthropic requires streaming for requests that may exceed ~10 minutes (large transcripts)."""
    if stop_event.is_set():
        raise ClaudeStopped()
    max_tokens = 65536 if "opus" in model.lower() else 32768
    kwargs: dict = {
        "model": model,
        "max_tokens": max_tokens,
        "messages": [{"role": "user", "content": user_text}],
    }
    blocks = _anthropic_blocks(system_text)
    if blocks:
        kwargs["system"] = blocks

    out: list[str] = []
    async with client.messages.stream(**kwargs) as stream:
        async for text in stream.text_stream:
            if stop_event.is_set():
                raise ClaudeStopped()
            out.append(text)
        await stream.get_final_message()

    return "".join(out)


_JSON_FENCE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)


def _extract_json_object(text: str) -> dict | None:
    text = text.strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    m = _JSON_FENCE.search(text)
    if m:
        try:
            return json.loads(m.group(1).strip())
        except json.JSONDecodeError:
            pass
    start = text.find("{")
    end = text.rfind("}")
    if start >= 0 and end > start:
        try:
            return json.loads(text[start : end + 1])
        except json.JSONDecodeError:
            return None
    return None


def _safe_sheet_title(name: str) -> str:
    illegal = "[]:*?/\\"
    s = "".join("_" if c in illegal else c for c in str(name))[:31]
    return s or "Sheet"

def write_xlsx_from_claude_json(path: Path, data: dict) -> None:
    """Accept { sheet_name, headers, rows } or { sheets: [ { name, headers, rows } ] }."""
    from openpyxl import Workbook

    path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    wb.remove(wb.active)

    def add_sheet(name: str, headers: list | None, rows: list) -> None:
        ws = wb.create_sheet(title=_safe_sheet_title(name))
        if headers:
            ws.append(list(headers))
        for row in rows:
            if row is not None:
                ws.append(list(row))

    if "sheets" in data and isinstance(data["sheets"], list):
        for sh in data["sheets"]:
            if not isinstance(sh, dict):
                continue
            add_sheet(
                str(sh.get("name") or sh.get("sheet_name") or "Sheet"),
                sh.get("headers"),
                sh.get("rows") or [],
            )
    else:
        add_sheet(
            str(data.get("sheet_name") or data.get("name") or "CutSheet"),
            data.get("headers"),
            data.get("rows") or [],
        )

    if not wb.sheetnames:
        ws = wb.create_sheet(_safe_sheet_title("Output"))
        ws.append(["Note"])
        ws.append(["No table JSON — see text cut sheet"])

    wb.save(path)


def write_xlsx_fallback_plain(path: Path, raw_text: str) -> None:
    """One column with full model output if JSON parsing fails."""
    from openpyxl import Workbook

    path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook()
    ws = wb.active
    ws.title = _safe_sheet_title("CutSheet")
    ws.append(["Content"])
    for line in raw_text.splitlines() or [raw_text]:
        ws.append([line])
    wb.save(path)


def _load_prompt_file(path: Path) -> str:
    if not path.exists():
        raise FileNotFoundError(f"Missing prompt file: {path}")
    return path.read_text(encoding="utf-8").strip()


async def run_claude_pipeline_async(
    *,
    transcripts_dir: Path = TRANSCRIPTS_DIR,
    out_text_dir: Path = OUT_TEXT,
    out_xlsx_dir: Path = OUT_XLSX,
    first_prompt_path: Path = DEFAULT_FIRST,
    second_prompt_path: Path = DEFAULT_SECOND,
    force: bool = False,
    stop_event: asyncio.Event,
    on_progress: Callable[[dict], None] | None = None,
) -> None:
    def emit(payload: dict) -> None:
        if on_progress:
            try:
                on_progress(payload)
            except Exception:
                log.exception("on_progress failed")

    api_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    if not api_key:
        raise ValueError("Set ANTHROPIC_API_KEY in .env for Claude.")

    model = (os.getenv("CLAUDE_MODEL") or "claude-sonnet-4-5").strip()

    p1_raw = _load_prompt_file(first_prompt_path)
    p2_raw = _load_prompt_file(second_prompt_path)

    json_files = sorted(
        p for p in transcripts_dir.glob("*.json") if p.is_file() and not p.name.startswith(".")
    )
    if not json_files:
        emit({"event": "claude_no_files", "message": "No transcript JSON in output_transcripts"})
        return

    total = len(json_files)
    emit({"event": "claude_start", "total": total, "message": f"{total} transcript(s), model {model}"})

    client = anthropic.AsyncAnthropic(api_key=api_key)

    for i, jpath in enumerate(json_files):
        if stop_event.is_set():
            emit({"event": "claude_stopped", "message": "Stopped by user"})
            return

        stem = jpath.stem
        first_out = out_text_dir / f"{stem}_after_first_prompt.txt"
        second_out = out_text_dir / f"{stem}_after_second_prompt.txt"
        xlsx_out = out_xlsx_dir / f"{stem}.xlsx"

        if first_out.exists() and second_out.exists() and xlsx_out.exists() and not force:
            emit(
                {
                    "event": "claude_skipped",
                    "file": stem,
                    "index": i,
                    "total": total,
                    "message": "_after_first_prompt.txt, _after_second_prompt.txt, and .xlsx already exist",
                },
            )
            continue

        try:
            data = json.loads(jpath.read_text(encoding="utf-8"))
        except json.JSONDecodeError as e:
            emit(
                {
                    "event": "claude_error",
                    "file": stem,
                    "index": i,
                    "total": total,
                    "message": f"Invalid JSON: {e}",
                },
            )
            continue

        transcript_text = transcript_blob_from_json(data)
        if not transcript_text.strip():
            emit(
                {
                    "event": "claude_error",
                    "file": stem,
                    "index": i,
                    "total": total,
                    "message": "Empty transcript in file",
                },
            )
            continue

        emit(
            {
                "event": "claude_step1",
                "file": stem,
                "index": i,
                "total": total,
                "message": "Claude: generating text cut sheet…",
                "pct": (i + 0.2) / max(total, 1),
            },
        )

        try:
            ph = "{transcript}"
            if ph not in p1_raw and "{TRANSCRIPT}" in p1_raw:
                ph = "{TRANSCRIPT}"
            sys1, user1 = _split_prompt_at_placeholder(p1_raw, ph, transcript_text)
            first_response_text = await _call_claude(client, model, sys1, user1, stop_event)
        except ClaudeStopped:
            emit({"event": "claude_cancelled", "file": stem, "index": i, "total": total, "message": "Stopped"})
            return
        except Exception as e:
            log.exception("Step 1 failed for %s", stem)
            emit(
                {
                    "event": "claude_error",
                    "file": stem,
                    "index": i,
                    "total": total,
                    "message": f"First prompt (first.txt) step: {e}",
                },
            )
            continue

        out_text_dir.mkdir(parents=True, exist_ok=True)
        first_out.write_text(first_response_text, encoding="utf-8")

        emit(
            {
                "event": "claude_step1_done",
                "file": stem,
                "index": i,
                "total": total,
                "message": f"Saved {first_out.name} (from prompts/first.txt)",
                "pct": (i + 0.55) / max(total, 1),
            },
        )

        if stop_event.is_set():
            emit({"event": "claude_stopped", "message": "Stopped after first Claude output"})
            return

        emit(
            {
                "event": "claude_step2",
                "file": stem,
                "index": i,
                "total": total,
                "message": "Claude: prompts/second.txt → text + Excel…",
                "pct": (i + 0.6) / max(total, 1),
            },
        )

        try:
            p2 = p2_raw
            if "{first_output}" in p2:
                sys2, user2 = _split_prompt_at_placeholder(p2, "{first_output}", first_response_text)
            elif "{cut_sheet}" in p2:
                sys2, user2 = _split_prompt_at_placeholder(p2, "{cut_sheet}", first_response_text)
            elif "{text}" in p2:
                sys2, user2 = _split_prompt_at_placeholder(p2, "{text}", first_response_text)
            elif "{CUT_SHEET}" in p2:
                sys2, user2 = _split_prompt_at_placeholder(p2, "{CUT_SHEET}", first_response_text)
            else:
                sys2, user2 = p2.strip(), first_response_text

            second_response_text = await _call_claude(client, model, sys2, user2, stop_event)
        except ClaudeStopped:
            emit({"event": "claude_cancelled", "file": stem, "index": i, "total": total, "message": "Stopped"})
            return
        except Exception as e:
            log.exception("Step 2 failed for %s", stem)
            emit(
                {
                    "event": "claude_error",
                    "file": stem,
                    "index": i,
                    "total": total,
                    "message": f"Second prompt (second.txt) step: {e}",
                },
            )
            continue

        second_out.write_text(second_response_text, encoding="utf-8")

        parsed = _extract_json_object(second_response_text)
        try:
            if parsed and isinstance(parsed, dict) and (parsed.get("rows") or parsed.get("sheets")):
                write_xlsx_from_claude_json(xlsx_out, parsed)
            else:
                write_xlsx_fallback_plain(xlsx_out, second_response_text)
        except Exception as e:
            emit(
                {
                    "event": "claude_error",
                    "file": stem,
                    "index": i,
                    "total": total,
                    "message": f"xlsx write: {e}",
                },
            )
            continue

        emit(
            {
                "event": "claude_done",
                "file": stem,
                "index": i,
                "total": total,
                "message": f"Saved {first_out.name}, {second_out.name}, {xlsx_out.name}",
                "pct": (i + 1) / max(total, 1),
            },
        )

    if not stop_event.is_set():
        emit({"event": "claude_all_done", "message": "All cut sheets processed", "total": total})


async def _cli_main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Claude cut sheet + xlsx from transcript JSONs")
    parser.add_argument("--force", action="store_true")
    a = parser.parse_args()
    await run_claude_pipeline_async(force=a.force, stop_event=asyncio.Event())


if __name__ == "__main__":
    asyncio.run(_cli_main())
