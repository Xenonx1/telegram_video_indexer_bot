"""Fallback for videos the bot cannot open itself (seen inside forum topics).
The user account forwards them once to MIRROR_CHANNEL_ID, and the bot reads the copy there."""
import asyncio
import logging

import config
import db
import indexer

log = logging.getLogger("mirror")
_lock = asyncio.Lock()      # one forward at a time, so a video is never copied twice
_ready = False


async def _copy_ids(chat_id, msg_ids):
    """{original msg_id: msg_id of its copy}, forwarding the ones not copied yet."""
    global _ready
    user = indexer._user
    async with _lock:
        if not _ready:
            await db._run("execute", "CREATE TABLE IF NOT EXISTS tvs_mirror (chat_id BIGINT, msg_id BIGINT, "
                                     "copy_id BIGINT NOT NULL, PRIMARY KEY (chat_id, msg_id))")
            await user.get_dialogs()      # a fresh string session must learn the chats first
            _ready = True
        rows = await db._run("fetch", "SELECT msg_id, copy_id FROM tvs_mirror WHERE chat_id=$1 "
                                      "AND msg_id = ANY($2::bigint[])", chat_id, msg_ids)
        have = {r["msg_id"]: r["copy_id"] for r in rows}
        todo = [i for i in msg_ids if i not in have]
        if todo:
            sent = await user.forward_messages(config.MIRROR_CHANNEL_ID, todo, from_peer=chat_id,
                                               drop_author=True, silent=True)
            for msg_id, copy in zip(todo, sent):
                if copy is not None:
                    have[msg_id] = copy.id
                    await db._run("execute", "INSERT INTO tvs_mirror VALUES ($1,$2,$3) ON CONFLICT (chat_id, msg_id) "
                                             "DO UPDATE SET copy_id=EXCLUDED.copy_id", chat_id, msg_id, copy.id)
        return have


async def fill(bot, chat_id, msg_ids, msgs):
    """Replace the messages the bot could not open with their copies."""
    msgs = list(msgs) or [None] * len(msg_ids)
    missing = [i for i, m in zip(msg_ids, msgs) if not getattr(m, "document", None)]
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
                await db._run("execute", "DELETE FROM tvs_mirror WHERE chat_id=$1 AND msg_id=$2", chat_id, i)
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
