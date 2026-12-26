"""Fallback for videos the bot cannot open itself (seen inside forum topics).
The user account forwards them once to MIRROR_CHANNEL_ID, and the bot reads the copy there."""
import asyncio
import logging
import random
import time

import config
import db
import indexer
from utils import media_of

log = logging.getLogger("mirror")
_lock = asyncio.Lock()      # one forward at a time, so a video is never copied twice
_ready = False


_wanted = {}        # chat_id -> {msg_id: None} seen in a search and not copied yet (copied first)
_refused = set()    # (chat_id, msg_id) that could not be copied, not retried until a restart
PAGE = 100          # videos looked at per step while working through a chat
_last_error = ""     # shown by /mirror
RESCAN = 6 * 3600   # a finished chat is looked at again after this, to catch new videos


async def _used():
    day = time.strftime("%Y-%m-%d", time.gmtime())
    used = await db.kv_get("mirror_count") or {}
    return used if used.get("day") == day else {"day": day, "n": 0, "stopped": False}


async def _remember_chat(chat_id):
    chats = await db.kv_get("mirror_chats", [])
    if chat_id not in chats:
        await db.kv_set("mirror_chats", chats + [chat_id])


async def _copy(chat_id, msg_ids):
    """Forward videos one at a time, with a pause after each, and remember the copies."""
    global _ready
    user = indexer._user
    async with _lock:
        if not _ready:
            await user.get_dialogs()      # a fresh string session must learn the chats first
            _ready = True
        for msg_id in msg_ids:
            used = await _used()
            if used["stopped"] or used["n"] >= config.MIRROR_DAILY_LIMIT:
                return
            used["n"] += 1                 # counted before sending, so failures count too
            await db.kv_set("mirror_count", used)
            normal = user.flood_sleep_threshold
            user.flood_sleep_threshold = 0     # a flood warning must reach us, not be slept through
            try:
                sent = await user.forward_messages(config.MIRROR_CHANNEL_ID, [msg_id], from_peer=chat_id,
                                                   drop_author=True, silent=True)
            except Exception as exc:
                if "Flood" in type(exc).__name__:
                    used["stopped"] = True
                    await db.kv_set("mirror_count", used)
                    log.warning("Flood warning: no more forwarding today")
                    raise
                if "MessageId" not in type(exc).__name__:
                    raise                      # not about this one video: stop the batch
                _refused.add((chat_id, msg_id))    # only this video, carry on with the rest
                sent = None
            finally:
                user.flood_sleep_threshold = normal
            if sent and sent[0] is not None:
                await db.mirror_save(chat_id, msg_id, sent[0].id)
            else:
                _refused.add((chat_id, msg_id))
            await asyncio.sleep(random.uniform(2, 3))


async def fill(bot, chat_id, msg_ids, msgs):
    """Used by searches: read copies that already exist, and queue the rest. Never forwards."""
    msgs = list(msgs) or [None] * len(msg_ids)
    missing = [i for i, m in zip(msg_ids, msgs) if not media_of(m)]
    if not (missing and indexer._user and config.MIRROR_CHANNEL_ID):
        return msgs
    try:
        have = await db.mirror_map(chat_id, missing)
        copies = {}
        if have:
            got = await bot.get_messages(config.MIRROR_CHANNEL_ID, ids=list(have.values()))
            copies = dict(zip(have, got))
            for i, m in copies.items():
                if m is None:       # the copy was deleted: queue it again
                    await db.mirror_delete(chat_id, i)
        queue = [i for i in missing if not copies.get(i) and (chat_id, i) not in _refused]
        if queue:
            _wanted.setdefault(chat_id, {}).update(dict.fromkeys(queue))
            await _remember_chat(chat_id)
        return [copies.get(i) or m for i, m in zip(msg_ids, msgs)]
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not read copies for %s: %s: %s", chat_id, type(exc).__name__, exc)
        return msgs


async def _missing(bot, chat_id, msg_ids):
    """Which of these the bot cannot open and has no copy of."""
    have = await db.mirror_map(chat_id, msg_ids)
    ids = [i for i in msg_ids if i not in have and (chat_id, i) not in _refused]
    if not ids:
        return []
    msgs = await bot.get_messages(chat_id, ids=ids)
    return [i for i, m in zip(ids, msgs) if not media_of(m)]


async def step(bot):
    """Copy at most one batch. Searched videos go first, then the backlog, newest first."""
    used = await _used()
    left = 0 if used["stopped"] else config.MIRROR_DAILY_LIMIT - used["n"]
    if left <= 0:
        return
    for chat_id in list(_wanted):
        ids = list(_wanted[chat_id])[:min(config.MIRROR_BATCH, left)]
        for i in ids:
            _wanted[chat_id].pop(i)
        if not _wanted[chat_id]:
            del _wanted[chat_id]
        ids = [i for i in ids if i not in await db.mirror_map(chat_id, ids)]
        if ids:
            await _copy(chat_id, ids)
            return
    # a fifth of the day's allowance is kept for videos people actually search
    left = min(left - config.MIRROR_DAILY_LIMIT // 5, config.MIRROR_BATCH)
    if left <= 0:
        return
    for chat_id in await db.kv_get("mirror_chats", []):
        for kind in ("", "img:"):
            key = f"mirror_pos:{chat_id}:{kind}"
            pos = await db.kv_get(key) or {"at": 0, "done": 0}
            if pos["done"] and time.time() - pos["done"] < RESCAN:
                continue
            at = 0 if pos["done"] else pos["at"]
            rows, more = await db.search(kind, PAGE, at, {"chat_id": chat_id})
            try:
                missing = await _missing(bot, chat_id, [r["msg_id"] for r in rows]) if rows else []
            except Exception as exc:  # noqa: BLE001
                global _last_error
                _last_error = f"chat {chat_id} skipped: {type(exc).__name__}: {str(exc)[:150]}"
                log.warning("Skipping chat %s for now: %s: %s", chat_id, type(exc).__name__, exc)
                await db.kv_set(key, {"at": at, "done": time.time()})
                continue
            if len(missing) <= left:        # this page is finished
                await db.kv_set(key, {"at": at + PAGE, "done": 0 if more else time.time()})
            else:
                await db.kv_set(key, {"at": at, "done": 0})
            if missing:
                await _copy(chat_id, missing[:left])
            return                          # one page per step keeps the load light


async def worker(bot):
    """Background copying at a steady pace."""
    if not (indexer._user and config.MIRROR_CHANNEL_ID):
        return
    await asyncio.sleep(60)
    try:        # find chats the bot cannot read without waiting for someone to search them
        for chat_id in await db.chat_ids():
            ids = await db.sample_msg_ids(chat_id)
            if ids and await _missing(bot, chat_id, ids):
                await _remember_chat(chat_id)
            await asyncio.sleep(2)
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not check which chats need copies: %s", exc)
    while True:
        try:
            await step(bot)
        except Exception as exc:  # noqa: BLE001
            global _last_error
            _last_error = f"{time.strftime('%H:%M UTC', time.gmtime())} {type(exc).__name__}: {str(exc)[:200]}"
            log.warning("Background copy: %s: %s", type(exc).__name__, exc)
        await asyncio.sleep(config.MIRROR_INTERVAL)


async def status(bot):
    """Why copying is or is not happening, in a few lines."""
    if not config.MIRROR_CHANNEL_ID:
        return "MIRROR_CHANNEL_ID is not set (or is not a number)."
    if not indexer._user:
        return "SESSION_STRING is missing, so nothing can be forwarded."
    used = await _used()
    lines = [f"Today: {used['n']}/{config.MIRROR_DAILY_LIMIT}",
             f"Stopped by a flood warning: {'YES, until 00:00 UTC' if used['stopped'] else 'no'}",
             f"Batch {config.MIRROR_BATCH}, interval {config.MIRROR_INTERVAL}s",
             f"Chats needing copies: {len(await db.kv_get('mirror_chats', []))}",
             f"Searched videos waiting: {sum(map(len, _wanted.values()))}"]
    for name, client in (("Bot", bot), ("Your account", indexer._user)):
        try:
            await client.get_messages(config.MIRROR_CHANNEL_ID, ids=[1])
            lines.append(f"{name} can open the mirror channel: yes")
        except Exception as exc:  # noqa: BLE001
            lines.append(f"{name} can open the mirror channel: NO ({type(exc).__name__})")
    try:
        rights = await bot.get_permissions(config.MIRROR_CHANNEL_ID, "me")
        lines.append(f"Bot is admin there: {'yes' if rights.is_admin else 'NO'}")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"Bot admin check failed: {type(exc).__name__}")
    lines.append(f"Last error: {_last_error or 'none since restart'}")
    lines.append(f"Refused by Telegram since restart: {len(_refused)}")
    known = {c["chat_id"]: c for c in await db.list_chats()}
    wanted = await db.kv_get("mirror_chats", [])
    if any(c not in known for c in wanted):          # forget removed chats
        wanted = [c for c in wanted if c in known]
        await db.kv_set("mirror_chats", wanted)
    for chat_id in wanted:
        seen, finished = 0, True
        for kind in ("", "img:"):
            pos = await db.kv_get(f"mirror_pos:{chat_id}:{kind}") or {"at": 0, "done": 0}
            seen += pos["at"]
            finished = finished and bool(pos["done"])
        total = known[chat_id]["videos"]
        state = "finished" if finished else f"checked about {min(seen, total)} of {total}"
        lines.append(f"- {known[chat_id]['title']}: {state}")
    return "\n".join(lines)


async def really_gone(chat_id, msg_ids):
    """Which of these the user account confirms are deleted. Without one, assume none."""
    if not indexer._user:
        return set()
    try:
        msgs = await indexer._user.get_messages(chat_id, ids=msg_ids)
        return {i for i, m in zip(msg_ids, msgs) if m is None}
    except Exception:  # noqa: BLE001
        return set()
