"""Fallback for videos the bot cannot open itself (seen inside forum topics).
The user account forwards them once to MIRROR_CHANNEL_ID, and the bot reads the copy there."""
import asyncio
import logging
import time

import config
import db
import indexer
from utils import media_of

log = logging.getLogger("mirror")
_lock = asyncio.Lock()      # one forward at a time, so a video is never copied twice
_ready = False


async def _copy_ids(chat_id, msg_ids):
    """{original msg_id: msg_id of its copy}, forwarding the ones not copied yet."""
    global _ready
    user = indexer._user
    async with _lock:
        if not _ready:
            await user.get_dialogs()      # a fresh string session must learn the chats first
            _ready = True
        have = await db.mirror_map(chat_id, msg_ids)
        todo = [i for i in msg_ids if i not in have]
        day = time.strftime("%Y-%m-%d", time.gmtime())
        used = await db.kv_get("mirror_count") or {}
        if used.get("day") != day:
            used = {"day": day, "n": 0, "stopped": False}
        room = 0 if used["stopped"] else max(config.MIRROR_DAILY_LIMIT - used["n"], 0)
        todo = todo[:min(room, config.MIRROR_PER_SEARCH)]
        if todo:
            used["n"] += len(todo)          # counted before sending, so failures count too
            await db.kv_set("mirror_count", used)
            normal = user.flood_sleep_threshold
            user.flood_sleep_threshold = 0      # a flood warning must reach us, not be slept through
            try:
                sent = await user.forward_messages(config.MIRROR_CHANNEL_ID, todo, from_peer=chat_id,
                                                   drop_author=True, silent=True)
            except Exception as exc:
                if "Flood" in type(exc).__name__:
                    used["stopped"] = True
                    await db.kv_set("mirror_count", used)
                    log.warning("Flood warning: no more forwarding today")
                raise
            finally:
                user.flood_sleep_threshold = normal
            for msg_id, copy in zip(todo, sent):
                if copy is not None:
                    have[msg_id] = copy.id
                    await db.mirror_save(chat_id, msg_id, copy.id)
        return have


async def fill(bot, chat_id, msg_ids, msgs):
    """Replace the messages the bot could not open with their copies."""
    msgs = list(msgs) or [None] * len(msg_ids)
    missing = [i for i, m in zip(msg_ids, msgs) if not media_of(m)]
    if not (missing and indexer._user and config.MIRROR_CHANNEL_ID):
        return msgs
    try:
        # shield: a slow inline query must not cancel between forwarding and saving
        have = await asyncio.shield(_copy_ids(chat_id, missing))
        ids = [i for i in missing if i in have]
        if not ids:
            return msgs
        copies = dict(zip(ids, await bot.get_messages(config.MIRROR_CHANNEL_ID, ids=[have[i] for i in ids])))
        for i, m in copies.items():
            if m is None:       # the copy was deleted: forward again on the next search
                await db.mirror_delete(chat_id, i)
        return [copies.get(i) or m for i, m in zip(msg_ids, msgs)]
    except Exception as exc:  # noqa: BLE001
        log.warning("Could not mirror videos from %s: %s: %s", chat_id, type(exc).__name__, exc)
        return msgs


async def really_gone(chat_id, msg_ids):
    """Which of these the user account confirms are deleted. Without one, assume none."""
    if not indexer._user:
        return set()
    try:
        msgs = await indexer._user.get_messages(chat_id, ids=msg_ids)
        return {i for i, m in zip(msg_ids, msgs) if m is None}
    except Exception:  # noqa: BLE001
        return set()
