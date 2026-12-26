"""Extras: search filters and prefixes, favorites, history, own tags, storage warning, summary, backup."""
import asyncio
import gzip
import json
import logging
import os
import re
import tempfile
import time
from datetime import datetime, timedelta, timezone

from telethon import Button, events

import config
import db
import deep
import indexer
from utils import IMAGE_PREFIX, fmt_size, split_image_query, tokenize

log = logging.getLogger("features")
_latest = {}        # user_id -> last inline query, to save only what they finished typing
_tasks = set()

_DUR = {"s": 1, "m": 60, "h": 3600}
_SIZE = {"kb": 1024, "mb": 1024 ** 2, "gb": 1024 ** 3}


def _date(text):
    for fmt in ("%Y-%m-%d", "%Y-%m", "%Y"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def parse(q):
    """'img: random: cat >10m topic:x' -> (words for the database, filters, {'fav':..,'similar':..})."""
    images, f, special, words = False, {}, {}, []
    for raw in (q or "").split():
        low = raw.lower()
        while True:         # prefixes may be typed with or without a space after them
            m = re.match(r"(img|random|fav):", low)
            if not m:
                break
            if m[1] == "img":
                images = True
            elif m[1] == "random":
                f["random"] = True
            else:
                special["fav"] = True
            low, raw = low[m.end():], raw[m.end():]
        if not low:
            continue
        if m := re.fullmatch(r"similar:(\d+)", low):
            special["similar"] = int(m[1])
        elif m := re.fullmatch(r"([<>])(\d+)([smh])", low):
            f["min_dur" if m[1] == ">" else "max_dur"] = int(m[2]) * _DUR[m[3]]
        elif m := re.fullmatch(r"([<>])(\d+)(kb|mb|gb)", low):
            f["min_size" if m[1] == ">" else "max_size"] = int(m[2]) * _SIZE[m[3]]
        elif (m := re.fullmatch(r"(after|before):([\d-]+)", low)) and _date(m[2]):
            f[m[1]] = _date(m[2])
        elif low.startswith("topic:") and tokenize(low[6:]):
            f.setdefault("topic", []).extend(tokenize(low[6:]))
        else:
            words.append(raw)
    text = " ".join(words)
    return (f"{IMAGE_PREFIX} {text}" if images else text), f, special


def words_only(q):
    return split_image_query(parse(q)[0])[1]


async def search(user_id, q, limit, offset):
    text, f, special = parse(q)
    if special.get("fav"):
        f["ids"] = await db.kv_get(f"fav:{user_id}", [])
    if "similar" in special:
        source = await db.video_row(special["similar"])
        if not source:
            return [], False
        words = [w for w in tokenize(source["title"]) if len(w) > 2 and w not in ("untitled", "photo")][:8]
        f["exclude_id"] = source["id"]
        f["chat_id"] = source["chat_id"]
        if words:
            f["any_words"] = words
        if source["mime"].startswith("image/"):
            text = IMAGE_PREFIX
    if f.get("random") and offset:
        return [], False
    return await db.search(text, limit, offset, f)


# ---------------- history ----------------
async def _remember(user_id, q):
    await asyncio.sleep(3)
    if _latest.get(user_id) != q:
        return              # still typing
    try:
        old = await db.kv_get(f"hist:{user_id}", [])
        await db.kv_set(f"hist:{user_id}", ([q] + [x for x in old if x != q])[:10])
    except Exception:  # noqa: BLE001
        log.exception("Could not save history")


def remember_later(user_id, q):
    q = (q or "").strip()[:100]
    _latest[user_id] = q
    if len(words_only(q)) >= 2:
        task = asyncio.create_task(_remember(user_id, q))
        _tasks.add(task)
        task.add_done_callback(_tasks.discard)


# ---------------- own tags ----------------
async def reapply_tags():
    """Re-indexing rebuilds a video's tags, so put the hand-made ones back."""
    for video_id, tags in (await db.kv_get("custom_tags", {})).items():
        await db.add_tags(int(video_id), tags)


# ---------------- storage and summary ----------------
async def storage_line():
    used, limit = await db.db_bytes(), config.STORAGE_LIMIT_MB * 1024 ** 2
    return f"Database: {fmt_size(used)} of {config.STORAGE_LIMIT_MB} MB ({used * 100 // limit}%)", used >= limit * 0.8


async def summary_text(previous):
    s = await db.stats()
    line, _ = await storage_line()
    added = f" ({s['videos'] - previous:+} since last summary)" if previous is not None else ""
    failed = len(await db.failed_jobs(1000))
    return f"Summary\nFiles: {s['videos']}{added}\nChats: {s['chats']}\nFailed scene jobs: {failed}\n{line}"


async def _tell_admins(bot, text):
    for admin in config.ADMIN_IDS:
        try:
            await bot.send_message(admin, text)
        except Exception:  # noqa: BLE001
            pass


async def upkeep(bot):
    """Once a day (rarely, so a sleeping database is hardly woken)."""
    await asyncio.sleep(60)
    while True:
        try:
            now = time.time()
            line, nearly_full = await storage_line()
            if nearly_full and now - await db.kv_get("warned_at", 0) > 80000:
                await _tell_admins(bot, f"Storage almost full. {line}\nSend /backup and free some space.")
                await db.kv_set("warned_at", now)
            last = await db.kv_get("summary")
            if not last or now - last["time"] >= 7 * 86400:
                if last:
                    await _tell_admins(bot, await summary_text(last["videos"]))
                await db.kv_set("summary", {"time": now, "videos": (await db.stats())["videos"]})
        except Exception:  # noqa: BLE001
            log.exception("Daily upkeep failed")
        await asyncio.sleep(86400)


# ---------------- backup ----------------
def _plain(value):
    return value.isoformat() if isinstance(value, datetime) else str(value)


async def write_backup(path):
    total = 0
    with gzip.open(path, "wt", encoding="utf-8") as out:
        def put(kind, row):
            out.write(json.dumps({"kind": kind, **row}, default=_plain) + "\n")

        for c in await db.list_chats():
            put("chat", {"chat_id": c["chat_id"], "title": c["title"]})
        for t in await db.all_topics():
            put("topic", {k: t[k] for k in ("chat_id", "topic_id", "title")})
        after = 0
        while rows := await db.export_videos(after, 1000):
            after = rows[-1]["id"]
            total += len(rows)
            for row in rows:
                put("video", row)
            for seg in await db.export_segments([r["id"] for r in rows]):
                put("segment", seg)
    return total


def _lines(path):
    with gzip.open(path, "rt", encoding="utf-8") as src:
        for line in src:
            yield json.loads(line)


async def read_backup(path, state):
    with_scenes = {r["video_id"] for r in _lines(path) if r["kind"] == "segment"}
    where, batch, total = {}, [], 0      # where: old video id -> (chat_id, msg_id)
    for row in _lines(path):
        kind = row.pop("kind")
        if kind == "chat":
            await db.add_chat(row["chat_id"], row["title"])
            state["chat_ids"].add(row["chat_id"])
        elif kind == "topic":
            await db.set_topic(row["chat_id"], row["topic_id"], row["title"])
        elif kind == "video":
            row["posted_at"] = datetime.fromisoformat(row["posted_at"])
            if row["id"] in with_scenes:
                where[row["id"]] = (row["chat_id"], row["msg_id"])
            batch.append(row)
            if len(batch) >= 500:
                total += await db.add_videos(batch)
                batch = []
    if batch:
        total += await db.add_videos(batch)

    async def save(old_id, segments):
        row = await db.video_row_by_msg(*where[old_id]) if old_id in where else None
        if row:
            await db.save_segments(row["id"], segments, segments[0]["source"])

    current, segments = None, []
    for r in _lines(path):               # a video's segments are next to each other in the file
        if r["kind"] != "segment":
            continue
        if r["video_id"] != current and segments:
            await save(current, segments)
            segments = []
        current = r["video_id"]
        segments.append({"start": r["start_sec"], "end": r["end_sec"], "speech": r["transcript_text"],
                         "visual": r["visual_action"], "tags": r["tags"], "source": r["source"]})
    if segments:
        await save(current, segments)
    await indexer.load_state()
    return total


# ---------------- commands ----------------
async def _replied_row(event):
    reply = await event.get_reply_message() if event.is_reply else None
    if not reply:
        return None
    row = await db.video_row_by_msg(event.chat_id, reply.id)
    if not row:
        info = indexer.media_info(reply, event.chat_id)
        row = await db.video_row_by_fp(info["fp"]) if info else None
    return row


def register(bot, state):
    def admin(e):
        return e.sender_id in config.ADMIN_IDS

    def command(pattern, admin_only=False, private=True):
        def wrap(fn):
            async def run(event):
                ok = admin(event) if admin_only else (admin(event) or config.PUBLIC_INLINE)
                if ok:
                    await fn(event)
            bot.add_event_handler(run, events.NewMessage(
                pattern=pattern, func=(lambda e: e.is_private) if private else None))
            return fn
        return wrap

    @command(r"^/(fav|unfav)(@\w+)?$", private=False)
    async def fav(event):
        row = await _replied_row(event)
        if not row:
            await event.respond("Reply to an indexed video or image.")
            return
        key = f"fav:{event.sender_id}"
        ids = [i for i in await db.kv_get(key, []) if i != row["id"]]
        if event.pattern_match.group(1) == "fav":
            ids.append(row["id"])
        await db.kv_set(key, ids[-500:])
        await event.respond(f"Saved favorites: {len(ids[-500:])}")

    @command(r"^/favs(@\w+)?$")
    async def favs(event):
        await event.respond("Your favorites:", buttons=[
            [Button.switch_inline("Videos", "fav:", same_peer=True)],
            [Button.switch_inline("Images", "img: fav:", same_peer=True)]])

    @command(r"^/history(@\w+)?(\s+clear)?$")
    async def history(event):
        key = f"hist:{event.sender_id}"
        if event.pattern_match.group(2):
            await db.kv_set(key, [])
        items = await db.kv_get(key, [])
        if not items:
            await event.respond("No saved searches.")
            return
        await event.respond("Recent searches (/history clear to remove):",
                            buttons=[[Button.switch_inline(q, q, same_peer=True)] for q in items])

    @command(r"^/tag(@\w+)?\s+(.+)$", admin_only=True, private=False)
    async def tag(event):
        row = await _replied_row(event)
        tags = tokenize(event.pattern_match.group(2))[:10]
        if not row or not tags:
            await event.respond("Reply to an indexed video or image: /tag word word")
            return
        saved = await db.kv_get("custom_tags", {})
        saved[str(row["id"])] = sorted(set(saved.get(str(row["id"]), []) + tags))
        await db.kv_set("custom_tags", saved)
        await db.add_tags(row["id"], tags)
        await event.respond("Tagged: " + " ".join("#" + t for t in tags))

    @command(r"^/mirror(@\w+)?$", admin_only=True)
    async def mirror_status(event):
        import mirror       # imported here because mirror is loaded after this module
        await event.respond(await mirror.status(bot))

    @command(r"^/delimages(@\w+)?(\s+yes)?$", admin_only=True)
    async def delimages(event):
        if config.INDEX_IMAGES:
            await event.respond("INDEX_IMAGES is on, so they would come back. Turn it off first.")
            return
        if not event.pattern_match.group(2):
            await event.respond(f"{await db.count_images()} images are in the index. "
                                "Send /delimages yes to remove them (files in your chats stay).")
            return
        if state["jobs"]:
            await event.respond("Send /stop first.")
            return
        await event.respond("Removing images, this can take a while...")
        try:
            total = await db.delete_images()
        except Exception as exc:  # noqa: BLE001
            log.exception("Removing images failed")
            await event.respond(f"Stopped: {type(exc).__name__}: {str(exc)[:200]}. It is safe to send again.")
            return
        try:
            await db.compact()
            note = ""
        except Exception as exc:  # noqa: BLE001
            log.warning("Compacting failed: %s", exc)
            note = " The space will be reused, but the size shown may not drop."
        line, _ = await storage_line()
        await event.respond(f"Removed {total} images.{note}\n{line}")

    @command(r"^/failed(@\w+)?$", admin_only=True)
    async def failed(event):
        jobs = await db.failed_jobs(10)
        await event.respond("\n".join(f"{j['video_id']}: {(j['error'] or 'no reason')[:200]}" for j in jobs)
                            or "No failed jobs.")

    @command(r"^/retry(@\w+)?$", admin_only=True)
    async def retry(event):
        n = await db.retry_failed()
        deep.wake()
        await event.respond(f"Queued {n} failed job(s) again. If the queue is paused, send /deepresume.")

    @command(r"^/summary(@\w+)?$", admin_only=True)
    async def summary(event):
        last = await db.kv_get("summary")
        await event.respond(await summary_text(last["videos"] if last else None))

    @command(r"^/backup(@\w+)?$", admin_only=True)
    async def backup(event):
        await event.respond("Making a backup...")
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, f"tvs_backup_{datetime.now(timezone.utc):%Y%m%d}.jsonl.gz")
            total = await write_backup(path)
            await bot.send_file(event.chat_id, path, caption=f"{total} files. Reply /restore to import.",
                                force_document=True)

    @command(r"^/restore(@\w+)?$", admin_only=True)
    async def restore(event):
        reply = await event.get_reply_message() if event.is_reply else None
        if not reply or not reply.document:
            await event.respond("Reply to a backup file with /restore.")
            return
        await event.respond("Restoring...")
        with tempfile.TemporaryDirectory() as folder:
            path = await reply.download_media(file=os.path.join(folder, "backup.gz"))
            try:
                total = await read_backup(path, state)
            except Exception as exc:  # noqa: BLE001
                log.exception("Restore failed")
                await event.respond(f"Restore stopped: {type(exc).__name__}: {str(exc)[:200]}")
                return
        await event.respond(f"Restored. {total} new files added.")
