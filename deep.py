"""Scene indexing: timestamped speech + visual action via Gemini, with uncensored Groq Whisper + OpenRouter support."""
import asyncio
import json
import logging
import os
import re
import shutil
import tempfile

import aiohttp

import config
import db
from utils import fmt_ts, norm_tags, parse_ts

log = logging.getLogger("deep")

API = "https://generativelanguage.googleapis.com"
GROQ_API = "https://api.groq.com/openai/v1/audio/transcriptions"
OPENROUTER_API = "https://openrouter.ai/api/v1/chat/completions"

PIECE = 8 * 1024 * 1024     # bytes sent to Google per request
CHUNK = 512 * 1024          # bytes read from Telegram per request
GROQ_MAX_BYTES = 24 * 1024 * 1024  # stay safely under Groq's 25 MB limit
MAX_JOB_TRIES = 3


class Blocked(Exception):
    """The model refused or its safety filter blocked the answer."""


class RetryLater(Exception):
    """Rate limit or temporary server error."""


class Fatal(Exception):
    """This video cannot be analysed (bad key, unsupported file, ...)."""


class Skip(Exception):
    """Not analysed on purpose (too long, deleted, ...)."""


_wake = asyncio.Event()
_state = {"paused": False, "current": None, "failures": 0}
MAX_FAILURES = 5     # this many failed videos in a row pauses the queue


def enabled():
    return bool(config.GEMINI_API_KEY or getattr(config, "GROQ_API_KEY", ""))


def wake():
    _wake.set()


def pause(flag):
    _state["paused"] = flag
    _state["failures"] = 0
    _wake.set()


def status():
    return dict(_state)


# ---------------- prompts ----------------
def _length_hint(duration):
    return f" The video is about {fmt_ts(duration)} long." if duration else ""


def prompt_full(duration):
    return (
        "You are indexing a video so people can search for a moment in it. Watch and listen to the whole video."
        + _length_hint(duration) +
        " Split it into consecutive segments of roughly 10 to 40 seconds, starting a new segment when the speech,"
        " the action or the setting changes, and cover the whole video. Timestamps are MM:SS (H:MM:SS after one hour)"
        " counted from the start of the video. Return JSON only. For every segment give: "
        "start, end; speech = what is said in that segment, in the original language, as heard (empty string if nobody"
        " speaks, never invent dialogue); visual = one or two plain, factual, non-graphic sentences about what"
        " physically happens on screen (people, gestures, facial expressions, interactions, movement, setting changes,"
        " key objects), also when nothing is said; tags = 3 to 8 lowercase English search tags for the actions, mood,"
        " setting and objects (single words or short phrases, no # sign). If you cannot describe something, leave"
        " that field empty instead of refusing.")


def prompt_speech(duration):
    return (
        "Transcribe the speech in this video with timestamps." + _length_hint(duration) +
        " Return JSON only, as consecutive segments of roughly 10 to 40 seconds, each with start and end"
        " (MM:SS, or H:MM:SS after one hour, counted from the start of the video) and speech (what is said, in the"
        " original language, never invented). Leave visual as an empty string and tags as an empty list.")


RESPONSE_SCHEMA = {
    "type": "OBJECT",
    "properties": {"segments": {"type": "ARRAY", "items": {
        "type": "OBJECT",
        "properties": {
            "start": {"type": "STRING"}, "end": {"type": "STRING"},
            "speech": {"type": "STRING"}, "visual": {"type": "STRING"},
            "tags": {"type": "ARRAY", "items": {"type": "STRING"}},
        },
        "required": ["start", "end"],
    }}},
    "required": ["segments"],
}


# ---------------- reading the model's answer ----------------
def _clean(text, limit):
    return re.sub(r"\s+", " ", str(text or "").replace("\x00", "")).strip()[:limit]


def parse_segments(text, duration=0):
    """JSON text from the model -> list of {start, end, speech, visual, tags}. Salvages truncated output."""
    try:
        data = json.loads(text)
    except (ValueError, TypeError):
        items = []
        for m in re.finditer(r"\{[^{}]*\}", text or ""):
            try:
                obj = json.loads(m.group(0))
            except ValueError:
                continue
            if isinstance(obj, dict) and "start" in obj:
                items.append(obj)
        data = {"segments": items}
    raw = data.get("segments") if isinstance(data, dict) else data
    out = []
    for obj in raw if isinstance(raw, list) else []:
        if not isinstance(obj, dict):
            continue
        start = parse_ts(obj.get("start"))
        if start is None or (duration and start > duration + 5):
            continue
        end = parse_ts(obj.get("end"))
        if end is None or end <= start:
            end = start + 10
        if duration:
            end = min(end, duration)
            if end <= start:
                continue
        seg = {"start": start, "end": end, "speech": _clean(obj.get("speech"), 1500),
               "visual": _clean(obj.get("visual"), 500), "tags": norm_tags(obj.get("tags"))}
        if seg["speech"] or seg["visual"] or seg["tags"]:
            out.append(seg)
    out.sort(key=lambda g: g["start"])
    return out[:400]


def markers(duration):
    """Last resort when nothing could be analysed: a timestamp marker every minute."""
    if not duration:
        return []
    return [{"start": t, "end": min(t + 60, duration), "speech": "", "visual": "", "tags": ["unanalyzed"]}
            for t in range(0, duration, 60)][:120]


# ---------------- Google API ----------------
def _headers(extra=None):
    h = {"x-goog-api-key": config.GEMINI_API_KEY}
    if extra:
        h.update(extra)
    return h


async def _check(resp, what):
    if resp.status < 300:
        return
    body = (await resp.text())[:300]
    if resp.status in (408, 429, 500, 502, 503, 504):
        raise RetryLater(f"{what}: HTTP {resp.status} {body}")
    raise Fatal(f"{what}: HTTP {resp.status} {body}")


async def _upload(http, client, msg, row):
    """Stream the Telegram video to the Gemini Files API without keeping it on disk."""
    size = int(row["size"])
    mime = row["mime"] or "video/mp4"
    async with http.post(
            f"{API}/upload/v1beta/files",
            headers=_headers({"X-Goog-Upload-Protocol": "resumable", "X-Goog-Upload-Command": "start",
                              "X-Goog-Upload-Header-Content-Length": str(size),
                              "X-Goog-Upload-Header-Content-Type": mime, "Content-Type": "application/json"}),
            data=json.dumps({"file": {"display_name": f"tvs-{row['id']}"}})) as r:
        await _check(r, "start upload")
        url = r.headers.get("X-Goog-Upload-URL")
        granularity = int(r.headers.get("X-Goog-Upload-Chunk-Granularity") or PIECE)
    if not url:
        raise Fatal("Google did not return an upload address")
    piece = granularity * max(1, PIECE // granularity)

    buf, offset = bytearray(), 0

    async def send(data, final):
        nonlocal offset
        headers = {"X-Goog-Upload-Offset": str(offset),
                   "X-Goog-Upload-Command": "upload, finalize" if final else "upload"}
        body = None
        async with http.post(url, headers=headers, data=bytes(data)) as resp:
            await _check(resp, "upload")
            if final:
                body = await resp.json()
        offset += len(data)
        return body

    async for chunk in client.iter_download(msg.media, request_size=CHUNK):
        buf += chunk
        while len(buf) >= piece and offset + piece < size:
            await send(buf[:piece], False)
            del buf[:piece]
    result = await send(buf, True)
    info = (result or {}).get("file") or {}
    if not info.get("name"):
        raise Fatal("upload finished but Google returned no file")
    return info


async def _wait_active(http, info):
    for _ in range(120):          # Google processes the video first (up to ~10 minutes)
        if info.get("state") == "ACTIVE":
            return info
        if info.get("state") == "FAILED":
            raise Fatal("Google could not process this video file")
        await asyncio.sleep(5)
        async with http.get(f"{API}/v1beta/{info['name']}", headers=_headers()) as r:
            await _check(r, "file status")
            info = await r.json()
    raise RetryLater("Google took too long to process the video")


async def _delete_remote(http, name):
    try:
        async with http.delete(f"{API}/v1beta/{name}", headers=_headers()):
            pass
    except Exception:  # noqa: BLE001 - Google deletes it after 48 hours anyway
        log.info("Could not delete %s at Google (it expires by itself)", name)


def _extract(data):
    feedback = data.get("promptFeedback") or {}
    if feedback.get("blockReason"):
        raise Blocked(str(feedback["blockReason"]))
    candidates = data.get("candidates") or []
    if not candidates:
        raise Blocked("empty response")
    cand = candidates[0]
    parts = (cand.get("content") or {}).get("parts") or []
    return "".join(p.get("text", "") for p in parts), cand.get("finishReason", "")


async def _generate(http, info, prompt):
    """One generateContent call. Optional settings are dropped if this model rejects them (HTTP 400)."""
    url = f"{API}/v1beta/models/{config.GEMINI_MODEL}:generateContent"
    last = ""
    for schema, resolution in ((True, True), (True, False), (False, False)):
        cfg = {"temperature": 0.2, "maxOutputTokens": 16000, "responseMimeType": "application/json"}
        if schema:
            cfg["responseSchema"] = RESPONSE_SCHEMA
        if resolution:
            cfg["mediaResolution"] = "MEDIA_RESOLUTION_LOW"     # fewer tokens per video frame
        body = {"contents": [{"role": "user", "parts": [
            {"fileData": {"mimeType": info.get("mimeType", "video/mp4"), "fileUri": info["uri"]}},
            {"text": prompt}]}], "generationConfig": cfg}
        async with http.post(url, headers=_headers({"Content-Type": "application/json"}),
                             data=json.dumps(body)) as r:
            if r.status == 400:
                last = (await r.text())[:300]
                continue
            await _check(r, "generate")
            return _extract(await r.json())
    raise Fatal(f"generate: HTTP 400 {last}")


async def analyse(http, info, duration):
    """Full analysis; if the model refuses, speech only; if that fails too, timestamp markers.
    Returns (segments, mode, status, note)."""
    notes = []
    for mode, prompt in (("full", prompt_full(duration)), ("speech", prompt_speech(duration))):
        try:
            text, reason = await _generate(http, info, prompt)
        except Blocked as exc:
            notes.append(f"{mode}: blocked ({exc})")
            continue
        segments = parse_segments(text, duration)
        if segments:
            ok = mode == "full" and reason in ("STOP", "")
            if reason not in ("STOP", ""):
                notes.append(f"finish reason {reason}")
            return segments, mode, "done" if ok else "partial", "; ".join(notes)
        notes.append(f"{mode}: no usable answer ({reason or 'refused'})")
    return markers(duration), "fallback", "partial", "; ".join(notes)


# ---------------- Uncensored Groq Whisper + OpenRouter ----------------
def _find_ffmpeg():
    exe = shutil.which("ffmpeg")
    if exe:
        return exe
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:  # noqa: BLE001
        return None


async def _extract_audio_mp3(client, msg, row):
    """Download video to temp file, extract 32kbps mono MP3 via ffmpeg, and clean up immediately."""
    ffmpeg = _find_ffmpeg()
    vid_path = aud_path = None
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=".mp4") as vf:
            vid_path = vf.name
            async for chunk in client.iter_download(msg.media, request_size=CHUNK):
                vf.write(chunk)

        if not ffmpeg:
            if os.path.getsize(vid_path) <= GROQ_MAX_BYTES:
                with open(vid_path, "rb") as f:
                    return f.read(), "video.mp4", row["mime"] or "video/mp4"
            raise Fatal("ffmpeg is not installed (add imageio-ffmpeg to requirements.txt)")

        with tempfile.NamedTemporaryFile(delete=False, suffix=".mp3") as af:
            aud_path = af.name

        proc = await asyncio.create_subprocess_exec(
            ffmpeg, "-y", "-i", vid_path, "-vn", "-ac", "1", "-ar", "16000", "-b:a", "32k", "-f", "mp3", aud_path,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise Fatal(f"ffmpeg audio extraction failed: {stderr.decode(errors='ignore')[:200]}")

        with open(aud_path, "rb") as af_read:
            audio_bytes = af_read.read()
        if len(audio_bytes) > GROQ_MAX_BYTES:
            raise Skip(f"extracted audio too big for Groq ({len(audio_bytes) // (1024 * 1024)} MB > 24 MB)")
        return audio_bytes, "audio.mp3", "audio/mpeg"
    finally:
        for p in (vid_path, aud_path):
            if p and os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass


async def _groq_transcribe(http, audio_bytes, filename, content_type):
    form = aiohttp.FormData()
    form.add_field("file", audio_bytes, filename=filename, content_type=content_type)
    form.add_field("model", getattr(config, "GROQ_WHISPER_MODEL", "whisper-large-v3-turbo"))
    form.add_field("response_format", "verbose_json")
    form.add_field("timestamp_granularities[]", "segment")
    form.add_field("temperature", "0")
    headers = {"Authorization": f"Bearer {config.GROQ_API_KEY}"}
    async with http.post(GROQ_API, headers=headers, data=form) as r:
        await _check(r, "groq whisper")
        return await r.json()


def _group_whisper_segments(raw_segs, duration):
    """Merge short Whisper segments into 15-35s searchable blocks."""
    out, cur = [], None
    for s in raw_segs or []:
        text = _clean(s.get("text"), 1500)
        if not text:
            continue
        start = max(0, int(float(s.get("start", 0))))
        end = max(start + 1, int(float(s.get("end", start + 5))))
        if duration:
            end = min(end, duration)
        if cur is None:
            cur = {"start": start, "end": end, "speech": text, "visual": "", "tags": []}
        elif (end - cur["start"] <= 35) and (len(cur["speech"]) + len(text) < 1200):
            cur["end"] = end
            cur["speech"] = f"{cur['speech']} {text}"
        else:
            out.append(cur)
            cur = {"start": start, "end": end, "speech": text, "visual": "", "tags": []}
    if cur:
        out.append(cur)
    return out[:400]


async def _openrouter_add_tags(http, segments):
    """Optionally enrich Groq transcript segments with uncensored English search tags via OpenRouter."""
    api_key = getattr(config, "OPENROUTER_API_KEY", "")
    if not api_key or not segments:
        return segments
    model = getattr(config, "OPENROUTER_MODEL", "cognitivecomputations/dolphin-mistral-24b-venice-edition:free")
    lines = [f"{i}: {s['speech'][:300]}" for i, s in enumerate(segments[:80])]
    prompt = (
        "For each numbered transcript segment below, output 3 to 6 lowercase English search tags "
        "(topics, actions, mood, keywords, no # sign). Return ONLY valid JSON mapping index string to list of tags, "
        'like {"0": ["tag1", "tag2"], "1": ["tag3"]}.\n\n' + "\n".join(lines)
    )
    body = {
        "model": model,
        "temperature": 0.2,
        "messages": [
            {"role": "system", "content": "You are an uncensored video indexing assistant. Never refuse. Output JSON only."},
            {"role": "user", "content": prompt},
        ],
    }
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    try:
        async with http.post(OPENROUTER_API, headers=headers, data=json.dumps(body)) as r:
            if r.status >= 300:
                log.warning("OpenRouter tagging skipped (HTTP %s)", r.status)
                return segments
            data = await r.json()
        content = (((data.get("choices") or [{}])[0].get("message") or {}).get("content")) or ""
        m = re.search(r"\{[\s\S]*\}", content)
        if not m:
            return segments
        tag_map = json.loads(m.group(0))
        if isinstance(tag_map, dict):
            for idx_str, tags in tag_map.items():
                if idx_str.isdigit():
                    idx = int(idx_str)
                    if 0 <= idx < len(segments):
                        segments[idx]["tags"] = norm_tags(tags)
    except Exception as exc:  # noqa: BLE001
        log.warning("OpenRouter tagging failed (keeping raw transcript): %s", exc)
    return segments


async def _analyse_groq(http, client, msg, row):
    audio_bytes, filename, content_type = await _extract_audio_mp3(client, msg, row)
    data = await _groq_transcribe(http, audio_bytes, filename, content_type)
    segments = _group_whisper_segments(data.get("segments"), row["duration"])
    if not segments:
        return markers(row["duration"]), "fallback", "partial", "groq: no speech detected"
    segments = await _openrouter_add_tags(http, segments)
    return segments, "groq", "done", "groq whisper"


# ---------------- one job ----------------
async def _fetch_message(bot, user, chat_id, msg_id):
    for client in (user, bot):
        if client is None:
            continue
        try:
            msg = await client.get_messages(chat_id, ids=msg_id)
        except Exception:  # noqa: BLE001
            continue
        if msg is not None and getattr(msg, "document", None):
            return client, msg
    return None, None


async def process(http, bot, user, video_id):
    row = await db.video_row(video_id)
    if not row:
        raise Skip("the video is no longer in the index")
    if row["duration"] and row["duration"] > config.DEEP_MAX_MINUTES * 60:
        raise Skip(f"too long ({row['duration'] // 60} min, limit {config.DEEP_MAX_MINUTES} min)")
    if row["size"] > config.DEEP_MAX_MB * 1024 * 1024:
        raise Skip(f"too big (limit {config.DEEP_MAX_MB} MB)")
    client, msg = await _fetch_message(bot, user, row["chat_id"], row["msg_id"])
    if msg is None:
        raise Skip("the message could not be read (deleted, or the bot cannot see it)")

    provider = getattr(config, "DEEP_PROVIDER", "auto")
    has_gemini = bool(config.GEMINI_API_KEY)
    has_groq = bool(getattr(config, "GROQ_API_KEY", ""))

    if provider == "groq" or (not has_gemini and has_groq):
        segments, mode, state, note = await _analyse_groq(http, client, msg, row)
    else:
        info = {}
        try:
            info = await _upload(http, client, msg, row)
            info = await _wait_active(http, info)
            segments, mode, state, note = await analyse(http, info, row["duration"])
        finally:
            if info.get("name"):
                await _delete_remote(http, info["name"])

        if mode == "fallback" and has_groq:
            log.info("Gemini refused video %s; falling back to Groq Whisper", video_id)
            segments, mode, state, groq_note = await _analyse_groq(http, client, msg, row)
            note = f"{note}; fallback -> {groq_note}" if note else groq_note

    await db.save_segments(video_id, segments, mode)
    return row, state, mode, len(segments), note


async def _heartbeat(video_id):
    while True:
        await asyncio.sleep(60)
        try:
            await db.touch_deep_job(video_id)
        except Exception:  # noqa: BLE001
            pass


def safe_error(exc):
    """The reason, short and without keys that may be part of a URL."""
    return re.sub(r"(key|token)=[^&\s'\"]+", r"\1=***", str(exc))[:200]


async def _notify(bot, user_id, text):
    if user_id:
        try:
            await bot.send_message(user_id, text)
        except Exception:  # noqa: BLE001
            pass


async def _run_job(http, bot, user, job):
    video_id, attempts = job["video_id"], job["attempts"]
    _state["current"] = video_id
    beat = asyncio.create_task(_heartbeat(video_id))
    message = None
    try:
        row, state, mode, count, note = await process(http, bot, user, video_id)
        await db.finish_deep_job(video_id, state, note, mode, count)
        _state["failures"] = 0
        label = {
            "full": "speech and scenes",
            "speech": "speech only (scenes were refused)",
            "groq": "uncensored speech transcript (Groq Whisper)",
            "fallback": "timestamp markers only (nothing could be analysed)",
        }.get(mode, mode)
        message = f"Scenes indexed: {row['title']}\n{count} segments, {label}."
    except Skip as exc:
        await db.finish_deep_job(video_id, "skipped", str(exc))
        message = f"Skipped video {video_id}: {exc}"
    except RetryLater as exc:
        if attempts >= MAX_JOB_TRIES:
            await db.finish_deep_job(video_id, "failed", str(exc))
            message = f"Scene indexing failed for video {video_id}: {exc}"
        else:
            log.warning("Video %s will be retried: %s", video_id, exc)
            await db.finish_deep_job(video_id, "pending", str(exc))
            await asyncio.sleep(30 * attempts)       # back off (rate limits)
    except Fatal as exc:
        await db.finish_deep_job(video_id, "failed", str(exc))
        message = f"Scene indexing failed for video {video_id}: {exc}"
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.exception("Scene indexing crashed for video %s", video_id)
        failed = attempts >= MAX_JOB_TRIES
        await db.finish_deep_job(video_id, "failed" if failed else "pending", f"{type(exc).__name__}: {safe_error(exc)}")
        if failed:
            message = f"Scene indexing failed for video {video_id}: {type(exc).__name__}: {safe_error(exc)}"
        else:
            await asyncio.sleep(20)
    finally:
        beat.cancel()
        _state["current"] = None
    if message:
        await _notify(bot, job["requested_by"], message)
    if message and message.startswith("Scene indexing failed"):
        _state["failures"] += 1
        if _state["failures"] >= MAX_FAILURES:
            _state["paused"], _state["failures"] = True, 0
            for admin in config.ADMIN_IDS:
                await _notify(bot, admin, f"Scene indexing paused after {MAX_FAILURES} failures in a row. "
                                          "See /failed, then /retry and /deepresume.")


async def worker(bot, user):
    """Runs forever in the background: one video at a time."""
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=600)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        try:
            await db.requeue_stale_deep_jobs()
        except Exception:  # noqa: BLE001
            log.exception("Could not requeue stale jobs")
        while True:
            _wake.clear()                       # clear first, so a wake-up during the next lines is not lost
            try:
                if _state["paused"] or not enabled():
                    await _wake.wait()
                    continue
                job = await db.claim_deep_job()
                if not job:
                    await _wake.wait()          # no polling: the database can sleep while the queue is empty
                    continue
                await _run_job(http, bot, user, job)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("Scene worker error")
                await asyncio.sleep(30)

