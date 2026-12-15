"""Scene indexing: timestamped speech + visual action for a video, analysed by the Gemini API.

Nothing heavy runs on this server. The video is streamed from Telegram to Google in 8 MB pieces
(no file on disk, about 10 MB of memory), analysed there, and the Google copy is deleted afterwards.
"""
import asyncio
import json
import logging
import re

import aiohttp

import config
import db
from utils import fmt_ts, norm_tags, parse_ts

log = logging.getLogger("deep")

API = "https://generativelanguage.googleapis.com"
PIECE = 8 * 1024 * 1024     # bytes sent to Google per request
CHUNK = 512 * 1024          # bytes read from Telegram per request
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
_state = {"paused": False, "current": None}


def enabled():
    return bool(config.GEMINI_API_KEY)


def wake():
    _wake.set()


def pause(flag):
    _state["paused"] = flag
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
    info = {}
    try:
        info = await _upload(http, client, msg, row)
        info = await _wait_active(http, info)
        segments, mode, state, note = await analyse(http, info, row["duration"])
    finally:
        if info.get("name"):
            await _delete_remote(http, info["name"])
    await db.save_segments(video_id, segments, mode)
    return row, state, mode, len(segments), note


async def _heartbeat(video_id):
    while True:
        await asyncio.sleep(60)
        try:
            await db.touch_deep_job(video_id)
        except Exception:  # noqa: BLE001
            pass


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
        label = {"full": "speech and scenes", "speech": "speech only (scenes were refused)",
                 "fallback": "timestamp markers only (nothing could be analysed)"}[mode]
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
        await db.finish_deep_job(video_id, "failed" if failed else "pending", f"{type(exc).__name__}: {exc}")
        if failed:
            message = f"Scene indexing failed for video {video_id}: {type(exc).__name__}"
        else:
            await asyncio.sleep(20)
    finally:
        beat.cancel()
        _state["current"] = None
    if message:
        await _notify(bot, job["requested_by"], message)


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
