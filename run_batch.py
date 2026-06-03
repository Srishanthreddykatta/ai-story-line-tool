"""
Drop audio files in input_audio/, run:  python run_batch.py

Writes one JSON per source file in output_transcripts/ (same base name as the audio).
Sentence-level segments with speaker, text, start_ts, end_ts — no per-word bloat.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import mimetypes
import os
import subprocess
from collections.abc import Callable
from pathlib import Path

import httpx
from dotenv import load_dotenv

from rev_transcript_parse import parse_rev_raw_transcript

_SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(_SCRIPT_DIR / ".env", override=True)

REV_AI_BASE = "https://api.rev.ai/speechtotext/v1"
AUDIO_EXT = frozenset(
    {".mp3", ".wav", ".m4a", ".flac", ".aac", ".ogg", ".wma", ".mp4", ".mov", ".webm", ".mkv"}
)
FFMPEG_TIMEOUT = int(os.getenv("FFMPEG_TIMEOUT_SECONDS", "1800"))
BITRATE = "64k"
SAMPLE_RATE = "16000"

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("batch")


class BatchStopped(Exception):
    """Raised when the user cancels the batch mid-run."""


def _normalize_rev_token(raw: str) -> str:
    """Strip BOM/quotes and accidental 'Bearer ' prefix from pasted tokens."""
    t = (raw or "").replace("\ufeff", "").strip()
    if len(t) >= 2 and t[0] == t[-1] and t[0] in "'\"":
        t = t[1:-1].strip()
    if t.lower().startswith("bearer "):
        t = t[7:].strip()
    return t


def _rev_token_from_env() -> str:
    return _normalize_rev_token(
        os.getenv("REV_AI_TOKEN", "") or os.getenv("REVAI_ACCESS_TOKEN", "")
    )


def _validate_rev_token_shape(token: str) -> None:
    if not token:
        return
    if len(token) < 8:
        raise ValueError(
            "REV_AI_TOKEN in .env is too short. Paste your full Rev Speech-to-Text access token from "
            "https://www.rev.ai/ (one line, no quotes)."
        )
    if len(token) < 40:
        log.warning(
            "REV_AI_TOKEN is quite short; if Rev returns 401, paste the full access token from https://www.rev.ai/"
        )


def _compress(src: Path, dest: Path) -> None:
    r = subprocess.run(
        [
            "ffmpeg",
            "-i",
            str(src),
            "-vn",
            "-ac",
            "1",
            "-ar",
            SAMPLE_RATE,
            "-b:a",
            BITRATE,
            "-threads",
            "0",
            "-y",
            str(dest),
        ],
        capture_output=True,
        text=True,
        timeout=FFMPEG_TIMEOUT,
    )
    if r.returncode != 0:
        raise RuntimeError(r.stderr[:800] if r.stderr else "ffmpeg failed")


def _prepare_media(src: Path, work: Path) -> tuple[Path, bool]:
    mb = float(os.getenv("COMPRESS_AUDIO_ABOVE_MB", "200"))
    threshold = int(mb * 1024 * 1024)
    if src.stat().st_size <= threshold:
        return src, False
    work.mkdir(parents=True, exist_ok=True)
    out = work / f"{src.stem}_for_rev.mp3"
    log.info("Compress %s (%s MB) → %s", src.name, round(src.stat().st_size / 1024 / 1024, 1), out.name)
    _compress(src, out)
    return out, True


def _emit(
    on_progress: Callable[[dict], None] | None,
    payload: dict,
) -> None:
    if on_progress:
        try:
            on_progress(payload)
        except Exception:
            log.exception("on_progress failed")


async def _submit(client: httpx.AsyncClient, token: str, media: Path) -> str:
    options = json.dumps({"skip_diarization": False, "language": "en"})
    headers = {"Authorization": f"Bearer {token}"}

    def read_file() -> tuple[str, bytes, str]:
        mime, _ = mimetypes.guess_type(str(media))
        if not mime:
            mime = "application/octet-stream"
        return media.name, media.read_bytes(), mime

    name, body, mime = await asyncio.to_thread(read_file)
    files = {"media": (name, body, mime)}
    data = {"options": options}

    r = await client.post(f"{REV_AI_BASE}/jobs", headers=headers, data=data, files=files, timeout=600.0)
    if r.status_code == 401:
        raise RuntimeError(
            "Rev.ai returned 401 Unauthorized — your access token is missing, wrong type, or expired.\n"
            "Use an API access token from https://www.rev.ai/ (sign in → Applications / API keys).\n"
            "In .env use: REV_AI_TOKEN=<paste token only> (no quotes, no 'Bearer ' prefix).\n"
            "Save the file as plain UTF-8 text and run again."
        )
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Rev submit {r.status_code}: {(r.text or '')[:400]}")
    return r.json()["id"]


async def _poll_done(
    client: httpx.AsyncClient,
    token: str,
    job_id: str,
    stop_event: asyncio.Event,
) -> None:
    headers = {"Authorization": f"Bearer {token}"}
    while True:
        if stop_event.is_set():
            raise BatchStopped()
        r = await client.get(f"{REV_AI_BASE}/jobs/{job_id}", headers=headers, timeout=60.0)
        r.raise_for_status()
        status = r.json().get("status", "")
        if status in ("transcribed", "completed"):
            return
        if status == "failed":
            raise RuntimeError(f"Rev job failed: {job_id}")
        for _ in range(5):
            if stop_event.is_set():
                raise BatchStopped()
            await asyncio.sleep(1)


async def _fetch_transcript(client: httpx.AsyncClient, token: str, job_id: str) -> dict:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.rev.transcript.v1.0+json",
    }
    r = await client.get(f"{REV_AI_BASE}/jobs/{job_id}/transcript", headers=headers, timeout=120.0)
    r.raise_for_status()
    return r.json()


def _build_output_payload(
    source: Path,
    job_id: str,
    parsed: dict,
) -> dict:
    sentences = parsed["sentences"]
    minimal = [
        {"speaker": s["speaker"], "text": s["text"], "start_ts": s["start_ts"], "end_ts": s["end_ts"]}
        for s in sentences
    ]
    return {
        "source_file": source.name,
        "source_stem": source.stem,
        "rev_job_id": job_id,
        "duration": parsed["duration"],
        "word_count": parsed["word_count"],
        "speakers": parsed["speakers"],
        "transcript": minimal,
        "sentences": sentences,
    }


async def _check_rev_auth(client: httpx.AsyncClient, token: str) -> None:
    r = await client.get(
        f"{REV_AI_BASE}/account",
        headers={"Authorization": f"Bearer {token}"},
        timeout=30.0,
    )
    if r.status_code == 401:
        raise RuntimeError(
            "Rev.ai rejected your token (401) on a test request.\n"
            "Open .env next to run_batch.py and set REV_AI_TOKEN to your Speech-to-Text access token only.\n"
            "Get or regenerate it at https://www.rev.ai/ — Applications / API keys (not a password).\n"
            "No quotes around the value; no spaces before/after the = sign."
        )
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Rev.ai auth check failed ({r.status_code}): {(r.text or '')[:400]}")


async def _process_one(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    token: str,
    src: Path,
    out_dir: Path,
    work_dir: Path,
    force: bool,
    stop_event: asyncio.Event,
    on_progress: Callable[[dict], None] | None,
    file_index: int,
    total_files: int,
) -> None:
    dest = out_dir / f"{src.stem}.json"
    if dest.exists() and not force:
        log.info("Skip (exists): %s", dest.name)
        _emit(
            on_progress,
            {
                "event": "skipped",
                "file": src.name,
                "index": file_index,
                "total": total_files,
                "message": "Already have transcript (use Force re-run)",
            },
        )
        return

    async with sem:
        if stop_event.is_set():
            _emit(
                on_progress,
                {
                    "event": "cancelled",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": "Stopped before start",
                },
            )
            return

        tmp_compressed: Path | None = None
        try:
            _emit(
                on_progress,
                {
                    "event": "compress",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": "Preparing audio (compress or copy)…",
                    "pct": 0.05 + 0.15 * (file_index / max(total_files, 1)),
                },
            )
            if stop_event.is_set():
                raise BatchStopped()

            media, did_compress = await asyncio.to_thread(_prepare_media, src, work_dir)
            if did_compress:
                tmp_compressed = media

            if stop_event.is_set():
                raise BatchStopped()

            _emit(
                on_progress,
                {
                    "event": "submit",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": "Uploading to Rev…",
                    "pct": 0.2 + 0.2 * (file_index / max(total_files, 1)),
                },
            )
            job_id = await _submit(client, token, media)
            log.info("Submitted %s → job %s", src.name, job_id)

            _emit(
                on_progress,
                {
                    "event": "poll",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": f"Rev job {job_id[:8]}… transcribing (this can take a while)",
                    "job_id": job_id,
                    "pct": 0.45 + 0.35 * (file_index / max(total_files, 1)),
                },
            )
            await _poll_done(client, token, job_id, stop_event)

            _emit(
                on_progress,
                {
                    "event": "fetch",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": "Downloading transcript…",
                    "pct": 0.85 + 0.1 * (file_index / max(total_files, 1)),
                },
            )
            raw = await _fetch_transcript(client, token, job_id)
            parsed = parse_rev_raw_transcript(raw)
            payload = _build_output_payload(src, job_id, parsed)
            dest.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
            log.info("Wrote %s (%s segments)", dest.name, len(parsed["sentences"]))
            _emit(
                on_progress,
                {
                    "event": "done",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": f"Saved — {len(parsed['sentences'])} segments",
                    "segments": len(parsed["sentences"]),
                },
            )
        except BatchStopped:
            _emit(
                on_progress,
                {
                    "event": "cancelled",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": "Stopped by user",
                },
            )
            log.warning("Stopped during %s", src.name)
        except Exception as e:
            err_path = out_dir / f"{src.stem}.error.txt"
            err_path.write_text(f"{type(e).__name__}: {e}\n", encoding="utf-8")
            log.error("Failed %s: %s", src.name, e)
            _emit(
                on_progress,
                {
                    "event": "error",
                    "file": src.name,
                    "index": file_index,
                    "total": total_files,
                    "message": str(e)[:500],
                },
            )
        finally:
            if tmp_compressed and tmp_compressed.exists():
                try:
                    tmp_compressed.unlink()
                except OSError:
                    pass


async def run_batch_async(
    input_dir: Path,
    output_dir: Path,
    work_dir: Path,
    force: bool,
    *,
    stop_event: asyncio.Event,
    on_progress: Callable[[dict], None] | None = None,
) -> None:
    """
    Run the full batch. Call ``stop_event.set()`` from another thread to request a graceful stop
    between poll intervals / before starting the next file phase.
    """
    token = _rev_token_from_env()
    if not token:
        raise ValueError(
            "Set REV_AI_TOKEN in .env next to run_batch.py (see .env.example). "
            "Use your Rev Speech-to-Text API access token only."
        )
    _validate_rev_token_shape(token)

    input_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)

    files = sorted(
        p
        for p in input_dir.iterdir()
        if p.is_file() and p.suffix.lower() in AUDIO_EXT and not p.name.startswith(".")
    )
    if not files:
        _emit(on_progress, {"event": "no_files", "message": "No audio files in input folder", "total": 0})
        log.warning("No audio files in %s (supported: %s)", input_dir, ", ".join(sorted(AUDIO_EXT)))
        return

    total = len(files)
    conc = max(1, int(os.getenv("BATCH_CONCURRENCY", "3")))
    sem = asyncio.Semaphore(conc)
    log.info("Processing %s file(s), concurrency=%s", total, conc)

    _emit(
        on_progress,
        {"event": "start", "total": total, "message": f"Found {total} file(s), concurrency {conc}"},
    )

    async with httpx.AsyncClient() as client:
        if stop_event.is_set():
            _emit(on_progress, {"event": "stopped", "message": "Stop was already set"})
            return

        _emit(on_progress, {"event": "auth", "message": "Checking Rev API token…", "pct": 0.02})
        await _check_rev_auth(client, token)
        _emit(on_progress, {"event": "auth_ok", "message": "Rev account OK", "pct": 0.04})

        tasks = [
            asyncio.create_task(
                _process_one(
                    client,
                    sem,
                    token,
                    f,
                    output_dir,
                    work_dir,
                    force,
                    stop_event,
                    on_progress,
                    i,
                    total,
                )
            )
            for i, f in enumerate(files)
        ]
        await asyncio.gather(*tasks)

    if stop_event.is_set():
        _emit(on_progress, {"event": "stopped", "message": "Batch stopped by user"})
    else:
        _emit(on_progress, {"event": "all_done", "message": "All files finished", "total": total})


async def main_async() -> None:
    parser = argparse.ArgumentParser(description="Batch transcribe audio in input_audio/ via Rev.ai")
    parser.add_argument("--input", type=Path, default=Path("input_audio"))
    parser.add_argument("--output", type=Path, default=Path("output_transcripts"))
    parser.add_argument("--work", type=Path, default=Path(".work"))
    parser.add_argument("--force", action="store_true", help="Overwrite existing JSON outputs")
    args = parser.parse_args()

    stop = asyncio.Event()
    try:
        await run_batch_async(args.input, args.output, args.work, args.force, stop_event=stop)
    except ValueError as e:
        raise SystemExit(str(e)) from e
    except RuntimeError as e:
        raise SystemExit(str(e)) from e


def main() -> None:
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
