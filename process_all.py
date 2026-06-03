"""
Auto-batch pipeline (parallel) — CLI only, no UI:
  1. Drop audio in numbered queue folders, e.g. input_audio/1/, input_audio/2/
     (loose files directly in input_audio/ are treated as queue "root", processed last)
  2. Run:  python process_all.py   (or double-click run.bat)
  3. Each queue folder is processed in order (1, then 2, …). Per queue, outputs go under:
       output_batches/2026-05-21_q1/
         transcripts/       <- Rev.ai JSON
         markdown/           <- cut sheets
         spreadsheets/       <- .xlsx (Pass 2 runs in parallel across ready cut sheets)

  Each audio file is deleted from input_audio/ as soon as that file's cut sheet is saved.
  Empty queue folders (1, 2, …) are removed when done.

  Env: BATCH_CONCURRENCY, CLAUDE_CONCURRENCY (cut sheets), SPREADSHEET_CONCURRENCY (xlsx, default 6).

Legacy flags (--bundle, --from-transcripts, --stems, etc.) still work for backward compat.
"""

import argparse
import asyncio
import json
import logging
import os
import re
from datetime import datetime
from pathlib import Path

import anthropic
from dotenv import load_dotenv

from claude_pipeline import (
    transcript_blob_from_json,
    _call_claude,
    _split_prompt_at_placeholder,
    _load_prompt_file,
    _extract_json_object,
)
from spreadsheet_xlsx import cut_sheet_xlsx_path_for_stem, write_styled_cutsheet_xlsx

load_dotenv(Path(__file__).resolve().parent / ".env", override=True)

SCRIPT_DIR = Path(__file__).resolve().parent
INPUT_AUDIO_DIR = SCRIPT_DIR / "input_audio"
BATCHES_DIR = SCRIPT_DIR / "output_batches"
TRANSCRIPTS_DIR = SCRIPT_DIR / "output_transcripts"
OUT_MD = SCRIPT_DIR / "output_markdown"
OUT_XLSX = SCRIPT_DIR / "output_spreadsheets"
LEGACY_FIRST_PASS_DIR = SCRIPT_DIR / "for first pass prompts"
SINGLE_SUBJECT_PASS_DIR = (
    LEGACY_FIRST_PASS_DIR / "updatedprompttest" / "single subject edition"
)
FIRST_PASS_DIR = LEGACY_FIRST_PASS_DIR
SPREADSHEET_PROMPT = SCRIPT_DIR / "prompts" / "spreadsheet_generation.txt"

AUDIO_EXT = frozenset(
    {".mp3", ".wav", ".m4a", ".flac", ".aac", ".ogg", ".wma", ".mp4", ".mov", ".webm", ".mkv"}
)

MODEL = "claude-opus-4-6"

FILE_PROMPT_MAP: dict[str, Path] = {
    "nilishawilliams":  FIRST_PASS_DIR / "16-22.txt",
    "lauren michele":   FIRST_PASS_DIR / "23-25.txt",
    "dr shiela":        FIRST_PASS_DIR / "23-25.txt",
    "rudy patel":       FIRST_PASS_DIR / "12-15.txt",
    "carey sperry":     FIRST_PASS_DIR / "12-15.txt",
    "joanna couch":     FIRST_PASS_DIR / "25mins.txt",
    "vanessa kahlon":   FIRST_PASS_DIR / "15min.txt",
    "genera robinson":  FIRST_PASS_DIR / "12-15.txt",
    "steffanie rivers": FIRST_PASS_DIR / "23-25.txt",
    "joanna johannes":  FIRST_PASS_DIR / "15min.txt",
    "nicole gillyard":  FIRST_PASS_DIR / "16-22.txt",
    "patrica gallagar": FIRST_PASS_DIR / "23-25.txt",
    "marcus lemonis":   FIRST_PASS_DIR / "25mins.txt",
}

DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS = FIRST_PASS_DIR / "23-25.txt"

_LEGACY_PROMPT_FILES = {
    "12-15": "12-15.txt",
    "16-22": "16-22.txt",
    "23-25": "23-25.txt",
    "25": "25mins.txt",
    "15": "15min.txt",
}
_SINGLE_SUBJECT_PROMPT_FILES = {
    "12-15": "12-15 mins.txt",
    "16-22": "16-22 mins.txt",
    "23-25": "23-25 mins.txt",
    "25": "25 mins.txt",
    "15": "15 mins.txt",
}

BUNDLE_PIPELINE_SUBDIR = "pipeline_output"


def _prompt_catalog() -> dict[str, str]:
    if (FIRST_PASS_DIR / _SINGLE_SUBJECT_PROMPT_FILES["12-15"]).is_file():
        return _SINGLE_SUBJECT_PROMPT_FILES
    return _LEGACY_PROMPT_FILES


def _prompt_file(key: str) -> Path:
    return FIRST_PASS_DIR / _prompt_catalog()[key]


def configure_first_pass_prompts(*, single_subject: bool) -> None:
    """Switch first-pass prompt folder (legacy vs updated single-subject edition)."""
    global FIRST_PASS_DIR, DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS, FILE_PROMPT_MAP
    FIRST_PASS_DIR = SINGLE_SUBJECT_PASS_DIR if single_subject else LEGACY_FIRST_PASS_DIR
    if not FIRST_PASS_DIR.is_dir():
        raise SystemExit(f"Prompt folder not found: {FIRST_PASS_DIR}")
    DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS = _prompt_file("23-25")
    FILE_PROMPT_MAP = {
        stem: _prompt_file(key)
        for stem, key in (
            ("nilishawilliams", "16-22"),
            ("lauren michele", "23-25"),
            ("dr shiela", "23-25"),
            ("rudy patel", "12-15"),
            ("carey sperry", "12-15"),
            ("joanna couch", "25"),
            ("vanessa kahlon", "15"),
            ("genera robinson", "12-15"),
            ("steffanie rivers", "23-25"),
            ("joanna johannes", "15"),
            ("nicole gillyard", "16-22"),
            ("patrica gallagar", "23-25"),
            ("marcus lemonis", "25"),
        )
    }
    label = "single subject edition" if single_subject else "legacy"
    _print(f"First-pass prompts ({label}): {_show_path(FIRST_PASS_DIR)}")


def _resolve_bundle_root(raw: str | Path) -> Path:
    p = Path(raw)
    if not p.is_absolute():
        p = (SCRIPT_DIR / p).resolve()
    return p.resolve()


def _create_batch_folder(queue_label: str) -> Path:
    """Create output_batches/YYYY-MM-DD_q{N}/ or _q{label}/ for this input queue."""
    BATCHES_DIR.mkdir(parents=True, exist_ok=True)
    today = datetime.now().strftime("%Y-%m-%d")
    safe = re.sub(r"[^\w.-]+", "_", queue_label.strip()) or "queue"
    prefix = f"{today}_q{safe}_"
    n = 1
    while True:
        batch_dir = BATCHES_DIR / f"{prefix}{n}"
        if not batch_dir.exists():
            break
        n += 1
    batch_dir.mkdir(parents=True)
    for sub in ("transcripts", "markdown", "spreadsheets"):
        (batch_dir / sub).mkdir()
    return batch_dir


def _get_audio_files(input_dir: Path) -> list[Path]:
    if not input_dir.exists():
        return []
    return sorted(
        p for p in input_dir.iterdir()
        if p.is_file() and p.suffix.lower() in AUDIO_EXT and not p.name.startswith(".")
    )


def _discover_input_queues() -> list[tuple[str, Path]]:
    """
    Numbered subfolders first (1, 2, 3, …), then optional loose files in input_audio/ root.
    """
    INPUT_AUDIO_DIR.mkdir(parents=True, exist_ok=True)
    numbered: list[tuple[int, str, Path]] = []
    for p in INPUT_AUDIO_DIR.iterdir():
        if p.is_dir() and p.name.isdigit():
            numbered.append((int(p.name), p.name, p))
    numbered.sort(key=lambda x: x[0])
    queues = [(label, path) for _, label, path in numbered]
    if _get_audio_files(INPUT_AUDIO_DIR):
        queues.append(("root", INPUT_AUDIO_DIR))
    return queues


def _delete_input_audio(src: Path, *, reason: str) -> None:
    if not src.exists():
        return
    try:
        src.unlink()
        _print(f"  Deleted {src.name} ({reason})")
    except OSError as e:
        _print(f"  Could not delete {src.name}: {e}")


def _try_remove_empty_queue_folder(folder: Path) -> None:
    if folder.resolve() == INPUT_AUDIO_DIR.resolve():
        return
    try:
        if folder.is_dir() and not any(folder.iterdir()):
            folder.rmdir()
            _print(f"  Removed empty queue folder {_show_path(folder)}")
    except OSError as e:
        _print(f"  Could not remove folder {folder.name}: {e}")


def apply_batch_paths(batch_dir: Path) -> None:
    """Point output dirs at the batch folder's subfolders."""
    global TRANSCRIPTS_DIR, OUT_MD, OUT_XLSX
    TRANSCRIPTS_DIR = batch_dir / "transcripts"
    OUT_MD = batch_dir / "markdown"
    OUT_XLSX = batch_dir / "spreadsheets"
    for d in (TRANSCRIPTS_DIR, OUT_MD, OUT_XLSX):
        d.mkdir(parents=True, exist_ok=True)


def apply_bundle_paths(bundle_root: Path) -> Path:
    """Point TRANSCRIPTS_DIR and cut-sheet output dirs at bundle_root/pipeline_output/..."""
    global TRANSCRIPTS_DIR, OUT_MD, OUT_XLSX
    inner = bundle_root / BUNDLE_PIPELINE_SUBDIR
    TRANSCRIPTS_DIR = inner / "output_transcripts"
    OUT_MD = inner / "output_markdown"
    OUT_XLSX = inner / "output_spreadsheets"
    for d in (TRANSCRIPTS_DIR, OUT_MD, OUT_XLSX):
        d.mkdir(parents=True, exist_ok=True)
    return inner


def prompt_path_from_filename_stem(stem: str) -> Path:
    """
    Infer first-pass prompt from audio/transcript stem (title often includes duration hint).
    Checks ranges before single-length hints so e.g. 12-15 does not match as 15min.
    """
    s = stem.lower()
    if re.search(r"12[\s._-]*15", s):
        return _prompt_file("12-15")
    if re.search(r"16[\s._-]*22", s):
        return _prompt_file("16-22")
    if re.search(r"16[\s._-]*20", s):
        return _prompt_file("16-22")
    if re.search(r"16[\s._-]*25", s):
        return _prompt_file("23-25")
    if re.search(r"23[\s._-]*25", s):
        return _prompt_file("23-25")
    if re.search(r"\b25\s*mins?\b", s) or re.search(r"\b25mins\b", s) or re.search(r"\b25[\s._-]*min\b", s):
        return _prompt_file("25")
    if re.search(r"\b15\s*mins?\b", s) or re.search(r"\b15mins\b", s) or re.search(r"\b15[\s._-]*min\b", s):
        return _prompt_file("15")
    return DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS


def _run_map_from_bundle_transcripts() -> dict[str, Path]:
    out: dict[str, Path] = {}
    for p in sorted(TRANSCRIPTS_DIR.glob("*.json"), key=lambda x: x.stem.lower()):
        stem = p.stem
        out[stem] = prompt_path_from_filename_stem(stem)
    return out


def _run_map_from_transcript_jsons() -> dict[str, Path]:
    """One entry per output_transcripts/*.json; known stems keep FILE_PROMPT_MAP prompts."""
    out: dict[str, Path] = {}
    for p in sorted(TRANSCRIPTS_DIR.glob("*.json"), key=lambda x: x.stem.lower()):
        stem = p.stem
        out[stem] = FILE_PROMPT_MAP.get(stem, DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS)
    return out

def _print(msg: str) -> None:
    print(msg, flush=True)


def _show_path(p: Path) -> str:
    try:
        return str(p.relative_to(SCRIPT_DIR))
    except ValueError:
        return str(p)


def _have_cut_sheet_outputs(stem: str) -> bool:
    return (OUT_MD / f"{stem}_cutsheet.md").exists()


async def process_one(
    client: anthropic.AsyncAnthropic,
    stem: str,
    first_prompt_path: Path,
    stop_event: asyncio.Event,
    *,
    force: bool = False,
    cut_sheet_only: bool = False,
    xlsx_only: bool = False,
) -> None:
    jpath = TRANSCRIPTS_DIR / f"{stem}.json"
    md_out = OUT_MD / f"{stem}_cutsheet.md"
    xlsx_out = cut_sheet_xlsx_path_for_stem(stem, OUT_XLSX)
    raw_json_path = OUT_XLSX / f"{stem.replace(' ', '_')}_spreadsheet_claude_raw.txt"

    have_cut = _have_cut_sheet_outputs(stem)
    have_xlsx = xlsx_out.exists()

    if xlsx_only:
        if not md_out.exists():
            _print(f"  SKIP {stem}: missing {md_out} (run full pipeline first)")
            return
        if not force and have_xlsx:
            _print(f"  SKIP {stem}: {xlsx_out.name} exists (use --force)")
            return
        cut_sheet_md = md_out.read_text(encoding="utf-8")
    else:
        if not jpath.exists():
            _print(f"  SKIP {stem}: transcript JSON not found")
            return

        if not force and have_cut and have_xlsx and not cut_sheet_only:
            _print(f"  SKIP {stem}: .md + .xlsx complete (use --force to redo)")
            return

        if not force and cut_sheet_only and have_cut:
            _print(f"  SKIP {stem}: cut sheet outputs exist (use --force to redo)")
            return

        cut_sheet_md = ""

        if not force and have_cut and not have_xlsx and not cut_sheet_only:
            _print(f"  [{stem}] Resuming: cut sheet on disk, running pass 2 only")
            cut_sheet_md = md_out.read_text(encoding="utf-8")
        else:
            data = json.loads(jpath.read_text(encoding="utf-8"))
            transcript_text = transcript_blob_from_json(data)
            if not transcript_text.strip():
                _print(f"  SKIP {stem}: empty transcript")
                return

            p1_raw = _load_prompt_file(first_prompt_path)
            _print(f"  [{stem}] Pass 1: Claude + {first_prompt_path.name}")
            ph = "{transcript}"
            if ph not in p1_raw and "{TRANSCRIPT}" in p1_raw:
                ph = "{TRANSCRIPT}"
            sys1, user1 = _split_prompt_at_placeholder(p1_raw, ph, transcript_text)
            cut_sheet_md = await _call_claude(client, MODEL, sys1, user1, stop_event)

            OUT_MD.mkdir(parents=True, exist_ok=True)
            md_out.write_text(cut_sheet_md, encoding="utf-8")
            _print(f"  [{stem}] Saved {_show_path(md_out)}")

    if cut_sheet_only:
        _print(f"  [{stem}] Pass 2 skipped (--cut-sheet-only)")
        _print(f"  [{stem}] DONE (cut sheet only)")
        return

    p2_raw = _load_prompt_file(SPREADSHEET_PROMPT)
    _print(f"  [{stem}] Pass 2: Claude + spreadsheet_generation.txt -> .xlsx")
    ph2 = "{cut_sheet}"
    if ph2 not in p2_raw and "{CUT_SHEET}" in p2_raw:
        ph2 = "{CUT_SHEET}"
    sys2, user2 = _split_prompt_at_placeholder(p2_raw, ph2, cut_sheet_md)
    second_resp = await _call_claude(client, MODEL, sys2, user2, stop_event)

    OUT_XLSX.mkdir(parents=True, exist_ok=True)
    raw_json_path.write_text(second_resp, encoding="utf-8")

    parsed = _extract_json_object(second_resp)
    if parsed and isinstance(parsed, dict) and isinstance(parsed.get("sheets"), list):
        try:
            write_styled_cutsheet_xlsx(xlsx_out, parsed)
            _print(f"  [{stem}] Saved {_show_path(xlsx_out)}")
        except Exception as e:
            _print(f"  [{stem}] ERROR building xlsx: {e}")
            fb = OUT_XLSX / f"{stem.replace(' ', '_')}_spreadsheet_ERROR.txt"
            fb.write_text(second_resp, encoding="utf-8")
            _print(f"  [{stem}] Raw response saved to {fb.name}")
    else:
        _print(f"  [{stem}] WARNING: no parseable JSON; saved raw to {raw_json_path.name}")
        err_xlsx = OUT_XLSX / f"{stem.replace(' ', '_')}_cut_sheet_PARSE_ERROR.xlsx"
        from openpyxl import Workbook

        wb = Workbook()
        ws = wb.active
        ws.title = "ParseError"
        ws.append(["Claude response was not valid JSON for spreadsheet builder."])
        ws.append(["See:"])
        ws.append([str(raw_json_path)])
        for line in second_resp.splitlines()[:200]:
            ws.append([line])
        wb.save(err_xlsx)

    _print(f"  [{stem}] DONE")


async def _run_one_input_queue(
    queue_label: str,
    queue_dir: Path,
    audio_files: list[Path],
    *,
    force: bool,
    token: str,
    client_claude: anthropic.AsyncAnthropic,
    rev_sem: asyncio.Semaphore,
    cut_sem: asyncio.Semaphore,
    xlsx_sem: asyncio.Semaphore,
    stop_event: asyncio.Event,
    work_dir: Path,
    first_prompt: Path | None = None,
    skip_xlsx: bool = False,
) -> None:
    """
    Per queue folder: Rev + cut sheets overlap across files; spreadsheets run in
    parallel as soon as each cut sheet is ready (not blocked on other files' Rev).
    """
    from run_batch import (
        _prepare_media,
        _submit,
        _poll_done,
        _fetch_transcript,
        _build_output_payload,
    )
    from rev_transcript_parse import parse_rev_raw_transcript
    import httpx

    batch_dir = _create_batch_folder(queue_label)
    apply_batch_paths(batch_dir)
    total = len(audio_files)
    xlsx_tasks: list[asyncio.Task[None]] = []

    _print(f"\n=== QUEUE {queue_label!r}: {batch_dir.name} ===")
    _print(f"  Input: {_show_path(queue_dir)} ({total} file(s))")
    _print(f"  Output: {_show_path(batch_dir)}")

    async def _run_xlsx(stem: str, prompt_path: Path, tag: str) -> None:
        async with xlsx_sem:
            try:
                await process_one(
                    client_claude, stem, prompt_path, stop_event, force=force, xlsx_only=True
                )
                _print(f"  {tag} | Spreadsheet DONE")
            except Exception as e:
                _print(f"  {tag} | Spreadsheet ERROR: {e}")

    async def _file_rev_and_cut_sheet(idx: int, src: Path) -> None:
        stem = src.stem
        tag = f"[q{queue_label} {idx}/{total}] {stem}"
        transcript_path = TRANSCRIPTS_DIR / f"{stem}.json"
        tmp_compressed: Path | None = None
        prompt_path = first_prompt if first_prompt else prompt_path_from_filename_stem(stem)

        async with rev_sem:
            _print(f"  {tag} | Rev: compressing ...")
            try:
                media, did_compress = await asyncio.to_thread(_prepare_media, src, work_dir)
                if did_compress:
                    tmp_compressed = media

                async with httpx.AsyncClient() as http:
                    _print(f"  {tag} | Rev: uploading ...")
                    job_id = await _submit(http, token, media)
                    _print(f"  {tag} | Rev: transcribing (job {job_id[:8]}...) ...")
                    await _poll_done(http, token, job_id, stop_event)
                    raw = await _fetch_transcript(http, token, job_id)

                parsed = parse_rev_raw_transcript(raw)
                payload = _build_output_payload(src, job_id, parsed)
                transcript_path.write_text(
                    json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8"
                )
                seg_count = len(parsed["sentences"])
                _print(f"  {tag} | Rev: DONE ({seg_count} segments)")
            except Exception as e:
                _print(f"  {tag} | Rev ERROR: {e}")
                return
            finally:
                if tmp_compressed and tmp_compressed.exists():
                    try:
                        tmp_compressed.unlink()
                    except OSError:
                        pass

        async with cut_sem:
            try:
                await process_one(
                    client_claude, stem, prompt_path, stop_event, force=force, cut_sheet_only=True
                )
            except Exception as e:
                _print(f"  {tag} | Cut sheet ERROR: {e}")
                return

        if not _have_cut_sheet_outputs(stem):
            _print(f"  {tag} | Cut sheet missing on disk; keeping audio")
            return

        _delete_input_audio(src, reason="cut sheet saved")
        if not skip_xlsx:
            xlsx_tasks.append(asyncio.create_task(_run_xlsx(stem, prompt_path, tag)))
            _print(f"  {tag} | Queued parallel spreadsheet")

    await asyncio.gather(
        *[_file_rev_and_cut_sheet(idx, af) for idx, af in enumerate(audio_files, 1)]
    )
    if xlsx_tasks:
        await asyncio.gather(*xlsx_tasks)

    _try_remove_empty_queue_folder(queue_dir)

    _print(f"\n=== QUEUE {queue_label!r} COMPLETE: {batch_dir.name} ===")
    _print(f"  Transcripts:   {_show_path(TRANSCRIPTS_DIR)}")
    _print(f"  Markdown:      {_show_path(OUT_MD)}")
    _print(f"  Spreadsheets:  {_show_path(OUT_XLSX)}")


async def _run_auto_batch(
    force: bool = False,
    *,
    first_prompt: Path | None = None,
    cut_sheet_only: bool = False,
) -> None:
    from run_batch import (
        _rev_token_from_env,
        _validate_rev_token_shape,
        _check_rev_auth,
    )
    import httpx

    queues = _discover_input_queues()
    if not queues:
        raise SystemExit(
            f"No input queues in {INPUT_AUDIO_DIR}\n"
            f"Create input_audio/1/, input_audio/2/, … with audio files, or drop files in input_audio/."
        )

    token = _rev_token_from_env()
    if not token:
        raise ValueError("Set REV_AI_TOKEN in .env")
    _validate_rev_token_shape(token)

    api_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    if not api_key:
        raise ValueError("Set ANTHROPIC_API_KEY in .env")

    rev_conc = max(1, int(os.getenv("BATCH_CONCURRENCY", "3")))
    cut_conc = max(1, int(os.getenv("CLAUDE_CONCURRENCY", "3")))
    xlsx_conc = max(1, int(os.getenv("SPREADSHEET_CONCURRENCY", "6")))

    _print("=== INPUT QUEUES (in order) ===")
    for label, folder in queues:
        n = len(_get_audio_files(folder))
        _print(f"  {label!r}: {_show_path(folder)} ({n} file(s))")
    _print(
        f"\nRev concurrency={rev_conc}, cut-sheet={cut_conc}, "
        f"spreadsheet={xlsx_conc}, model={MODEL}"
    )
    if first_prompt:
        _print(f"First-pass prompt override: {_show_path(first_prompt)}")
    if cut_sheet_only:
        _print("Mode: cut sheet only (no spreadsheet pass)\n")
    else:
        _print("Pipeline: Rev + cut sheets overlap; spreadsheets parallel per ready file\n")

    rev_sem = asyncio.Semaphore(rev_conc)
    cut_sem = asyncio.Semaphore(cut_conc)
    xlsx_sem = asyncio.Semaphore(xlsx_conc)
    stop_event = asyncio.Event()
    work_dir = SCRIPT_DIR / ".work"
    work_dir.mkdir(parents=True, exist_ok=True)
    client_claude = anthropic.AsyncAnthropic(api_key=api_key)

    async with httpx.AsyncClient() as http_auth:
        await _check_rev_auth(http_auth, token)
    _print("Rev.ai auth OK\n")

    ran_any = False
    for queue_label, queue_dir in queues:
        audio_files = _get_audio_files(queue_dir)
        if not audio_files:
            _print(f"\n--- Skip queue {queue_label!r}: no audio files ---")
            continue
        ran_any = True
        await _run_one_input_queue(
            queue_label,
            queue_dir,
            audio_files,
            force=force,
            token=token,
            client_claude=client_claude,
            rev_sem=rev_sem,
            cut_sem=cut_sem,
            xlsx_sem=xlsx_sem,
            stop_event=stop_event,
            work_dir=work_dir,
            first_prompt=first_prompt,
            skip_xlsx=cut_sheet_only,
        )

    if not ran_any:
        raise SystemExit("All queue folders were empty. Add audio and run again.")

    _print("\n=== ALL QUEUES DONE ===")


async def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Process input_audio/1, input_audio/2, … in order; parallel spreadsheets. "
            "Legacy flags (--bundle, --from-transcripts, --stems) still work."
        ),
    )
    parser.add_argument("--force", action="store_true", help="Redo even if outputs exist")
    parser.add_argument(
        "--only",
        metavar="STEM",
        type=str,
        default=None,
        help='Process only this stem, e.g. --only "rudy patel"',
    )
    parser.add_argument(
        "--cut-sheet-only",
        action="store_true",
        help="Only run pass 1 (no spreadsheet API call)",
    )
    parser.add_argument(
        "--xlsx-only",
        action="store_true",
        help="Only run pass 2 from existing output_markdown/*_cutsheet.md",
    )
    parser.add_argument(
        "--from-transcripts",
        action="store_true",
        help="Process each output_transcripts/*.json (legacy mode)",
    )
    parser.add_argument(
        "--stems",
        nargs="+",
        metavar="STEM",
        default=None,
        help='Process only these names (legacy mode)',
    )
    parser.add_argument(
        "--bundle",
        metavar="DIR",
        type=str,
        default=None,
        help="Folder with audio; writes to DIR/pipeline_output/ (legacy mode)",
    )
    parser.add_argument(
        "--rev-first",
        action="store_true",
        help="With --bundle: run Rev.ai before Claude (legacy mode)",
    )
    parser.add_argument(
        "--single-subject-prompts",
        action="store_true",
        help=(
            "Use for first pass prompts/updatedprompttest/single subject edition/ "
            "(12-15 mins.txt, 16-22 mins.txt, …) instead of legacy .txt prompts"
        ),
    )
    parser.add_argument(
        "--first-prompt",
        metavar="FILE",
        type=Path,
        default=None,
        help="Override first-pass cut sheet prompt file",
    )
    parser.add_argument(
        "--batch-dir",
        metavar="DIR",
        type=Path,
        default=None,
        help="Read/write transcripts and markdown under this output_batches/... folder",
    )
    args = parser.parse_args()

    if args.single_subject_prompts:
        configure_first_pass_prompts(single_subject=True)

    if args.first_prompt:
        fp = args.first_prompt if args.first_prompt.is_absolute() else (SCRIPT_DIR / args.first_prompt)
        args.first_prompt = fp.resolve()
        if not args.first_prompt.is_file():
            parser.error(f"--first-prompt not found: {args.first_prompt}")

    if args.batch_dir:
        bd = args.batch_dir if args.batch_dir.is_absolute() else (SCRIPT_DIR / args.batch_dir)
        bd = bd.resolve()
        if not bd.is_dir():
            parser.error(f"--batch-dir not found: {bd}")
        apply_batch_paths(bd)
        _print(f"Batch output: {_show_path(bd)}")

    using_legacy = any([args.from_transcripts, args.stems, args.bundle, args.only,
                        args.xlsx_only])

    if not using_legacy:
        await _run_auto_batch(
            force=args.force,
            first_prompt=args.first_prompt,
            cut_sheet_only=args.cut_sheet_only,
        )
        return

    # ---- legacy modes below (unchanged) ----

    if args.stems and args.from_transcripts:
        parser.error("Use either --stems or --from-transcripts, not both")
    if args.bundle and args.from_transcripts:
        parser.error("Use either --bundle or --from-transcripts, not both")
    if args.rev_first and not args.bundle:
        parser.error("--rev-first requires --bundle")

    if args.bundle:
        bundle_root = _resolve_bundle_root(args.bundle)
        bundle_root.mkdir(parents=True, exist_ok=True)
        apply_bundle_paths(bundle_root)
        _print(f"[Bundle] {bundle_root}")
        _print(f"[Bundle] pipeline_output -> {_show_path(bundle_root / BUNDLE_PIPELINE_SUBDIR)}")
        if args.rev_first:
            from run_batch import run_batch_async

            stop_rev = asyncio.Event()
            await run_batch_async(
                bundle_root,
                TRANSCRIPTS_DIR,
                SCRIPT_DIR / ".work",
                args.force,
                stop_event=stop_rev,
            )
        to_run = _run_map_from_bundle_transcripts()
        if not to_run:
            raise SystemExit(
                f"No JSON in {TRANSCRIPTS_DIR}. Add audio to {bundle_root}, then re-run with --rev-first."
            )
    elif args.from_transcripts:
        to_run = _run_map_from_transcript_jsons()
        if not to_run:
            raise SystemExit(f"No JSON in {TRANSCRIPTS_DIR}. Run: python run_batch.py")
    elif args.stems:
        to_run = {}
        for raw in args.stems:
            key = raw.strip()
            if key not in FILE_PROMPT_MAP:
                parser.error(
                    f"Unknown stem {key!r}. Add it to FILE_PROMPT_MAP or check spelling. "
                    f"Known: {', '.join(sorted(FILE_PROMPT_MAP))}"
                )
            to_run[key] = FILE_PROMPT_MAP[key]
    else:
        to_run = dict(FILE_PROMPT_MAP)

    if args.stems:
        want = [s.strip() for s in args.stems]
        bad = [w for w in want if w not in to_run]
        if bad:
            parser.error(
                f"Stem(s) not in this run: {bad}. Available here: {', '.join(sorted(to_run))}"
            )
        to_run = {w: to_run[w] for w in want}

    if args.only is not None:
        if args.stems:
            parser.error("Use either --only or --stems, not both")
        key = args.only.strip()
        if key not in to_run:
            parser.error(f"Unknown stem {key!r}. Known: {', '.join(sorted(to_run))}")
        to_run = {key: to_run[key]}

    if args.bundle:
        for stem, pr in to_run.items():
            if pr == DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS:
                _print(
                    f"[Bundle] {stem!r}: no 12-15 / 16-22 / 23-25 / 15min / 25mins in filename "
                    f"-> using {DEFAULT_FIRST_PASS_FOR_UNKNOWN_STEMS.name}"
                )

    api_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    if not api_key:
        raise ValueError("Set ANTHROPIC_API_KEY in .env")

    client = anthropic.AsyncAnthropic(api_key=api_key)
    stop_event = asyncio.Event()

    claude_conc = max(1, int(os.getenv("CLAUDE_CONCURRENCY", "3")))
    sem = asyncio.Semaphore(claude_conc)

    total = len(to_run)
    scope = f'only "{next(iter(to_run))}"' if total == 1 else f"{total} transcripts"
    _print(f"Processing {scope} with model={MODEL}, concurrency={claude_conc}")
    if args.cut_sheet_only:
        _print("(mode: cut-sheet only)\n")
    elif args.xlsx_only:
        _print("(mode: xlsx only from saved .md)\n")
    elif args.force:
        _print("(--force)\n")
    else:
        _print("(skip complete stems unless --force)\n")

    async def _run_one(idx: int, stem: str, prompt_path: Path) -> None:
        async with sem:
            _print(f"--- [{idx}/{total}] {stem} (started) ---")
            try:
                await process_one(
                    client,
                    stem,
                    prompt_path,
                    stop_event,
                    force=args.force,
                    cut_sheet_only=args.cut_sheet_only,
                    xlsx_only=args.xlsx_only,
                )
            except Exception as e:
                _print(f"  ERROR [{stem}]: {e}")
            _print(f"--- [{idx}/{total}] {stem} (finished) ---\n")

    tasks = [
        asyncio.create_task(
            _run_one(idx, stem, args.first_prompt if args.first_prompt else prompt_path)
        )
        for idx, (stem, prompt_path) in enumerate(to_run.items(), 1)
    ]
    await asyncio.gather(*tasks)

    _print("=== ALL DONE ===")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
