"""Turns Telegram messages into database rows, and scans whole chats (resumable)."""
import asyncio
import logging
import time

from telethon.tl.types import (
    DocumentAttributeAnimated,
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    InputMessagesFilterDocument,
    InputMessagesFilterPhotos,
    DocumentAttributeSticker,
    MessageMediaPhoto,
    InputMessagesFilterVideo,
    MessageActionTopicCreate,
    MessageActionTopicEdit,
)

import config
import db
from utils import make_fp, make_meta, make_search_text, slug

log = logging.getLogger("indexer")

BATCH = 100              # videos saved to the database in one go
CHECKPOINT_EVERY = 300   # messages between progress saves
REFRESH_EVERY = 600      # seconds between topic-title refreshes of one chat

_chat_titles = {}        # chat_id -> group title
_topics = {}             # (chat_id, topic_id) -> topic title
_forum = {}              # chat_id -> True if the supergroup has topics enabled
_last_refresh = {}       # chat_id -> time of the last topic refresh
_root_tried = {}         # (chat_id, topic_id) -> time we last tried to read the topic's first message
_user = None             # user account, if any: it can list topics with their current names


# ---------------- group and topic names ----------------
async def load_state():
    for r in await db.list_chats():
        _chat_titles[r["chat_id"]] = r["title"]
    for r in await db.all_topics():
        _topics[(r["chat_id"], r["topic_id"])] = r["title"]


async def repair_titles():
    """Put group and topic tags on videos saved before the names were known.
    Slow on a big library, so it runs in the background and never delays startup."""
    try:
        for c in await db.list_chats():
            await db.apply_chat_title(c["chat_id"], c["title"])
        for (chat_id, topic_id), title in list(_topics.items()):
            await db.apply_topic_title(chat_id, topic_id, title)
            await asyncio.sleep(0.1)
        log.info("Title repair finished")
    except Exception:  # noqa: BLE001
        log.exception("Title repair failed")


def set_user(user):
    global _user
    _user = user


def set_chat_title(chat_id, title):
    _chat_titles[chat_id] = title


def topic_id_of(msg, is_forum):
    """Topic a message belongs to. Messages outside any topic are in the 'General' topic (id 1)."""
    reply = getattr(msg, "reply_to", None)
    if reply is not None and getattr(reply, "forum_topic", False):
        return getattr(reply, "reply_to_top_id", None) or getattr(reply, "reply_to_msg_id", None)
    return 1 if is_forum else None


async def _is_forum(client, chat_id):
    if chat_id not in _forum:
        try:
            entity = await client.get_entity(chat_id)
        except Exception:  # noqa: BLE001
            return False   # not cached, try again next time
        _forum[chat_id] = bool(getattr(entity, "forum", False))
    return _forum[chat_id]


async def _save_topic(chat_id, topic_id, title):
    if title and _topics.get((chat_id, topic_id)) != title:
        _topics[(chat_id, topic_id)] = title
        await db.set_topic(chat_id, topic_id, title)
        await db.apply_topic_title(chat_id, topic_id, title)   # also covers renames


def _topics_request(chat_id, offset_date, offset_id, offset_topic):
    """The 'list forum topics' request lives in a different place depending on the Telethon version."""
    from telethon.tl import functions
    args = dict(offset_date=offset_date, offset_id=offset_id, offset_topic=offset_topic, limit=100)
    if hasattr(functions.channels, "GetForumTopicsRequest"):
        return functions.channels.GetForumTopicsRequest(channel=chat_id, **args)
    if hasattr(functions.messages, "GetForumTopicsRequest"):
        return functions.messages.GetForumTopicsRequest(peer=chat_id, **args)
    return None


async def _title_from_root(client, chat_id, topic_id):
    """Fallback: a topic's first message is the service message that created it and carries its name."""
    if topic_id == 1:
        return "General"
    key = (chat_id, topic_id)
    if time.time() - _root_tried.get(key, 0) < REFRESH_EVERY:
        return ""
    _root_tried[key] = time.time()
    try:
        msg = await client.get_messages(chat_id, ids=topic_id)
    except Exception as exc:  # noqa: BLE001
        log.info("Could not read topic %s of chat %s: %s: %s", topic_id, chat_id, type(exc).__name__, exc)
        return ""
    action = getattr(msg, "action", None)
    title = getattr(action, "title", "") if isinstance(action, MessageActionTopicCreate) else ""
    if title:
        await _save_topic(chat_id, topic_id, title)
    return title or ""


async def refresh_topics(client, chat_id, force=False):
    """Read all topic titles of a forum supergroup (at most once per REFRESH_EVERY seconds)."""
    now = time.time()
    if not force and now - _last_refresh.get(chat_id, 0) < REFRESH_EVERY:
        return
    _last_refresh[chat_id] = now
    if not await _is_forum(client, chat_id):
        return
    from telethon.tl.types import ForumTopic
    offset_date, offset_id, offset_topic = None, 0, 0
    try:
        for _ in range(30):
            req = _topics_request(chat_id, offset_date, offset_id, offset_topic)
            if req is None:
                log.info("This Telethon version has no topic-list request; reading topic names one by one")
                return
            res = await client(req)
            for t in res.topics:
                if isinstance(t, ForumTopic):
                    await _save_topic(chat_id, t.id, t.title)
            if len(res.topics) < 100:
                break
            last = res.topics[-1]
            offset_topic, offset_id = last.id, getattr(last, "top_message", 0)
            msg = next((m for m in res.messages if m.id == offset_id), None)
            offset_date = msg.date if msg else None
    except Exception as exc:  # noqa: BLE001
        log.info("Could not read topics of chat %s: %s: %s", chat_id, type(exc).__name__, exc)


async def handle_topic_service(msg, chat_id):
    """Live: a topic was created or renamed. Returns True if the message was such a service message."""
    action = getattr(msg, "action", None)
    if isinstance(action, MessageActionTopicCreate):
        await _save_topic(chat_id, msg.id, action.title)
        return True
    if isinstance(action, MessageActionTopicEdit):
        topic_id = topic_id_of(msg, True)
        if topic_id and getattr(action, "title", None):
            await _save_topic(chat_id, topic_id, action.title)
        return True
    return False


async def context_for(client, msg, chat_id):
    """(group title, topic id, topic title) of a message."""
    forum = await _is_forum(client, chat_id)
    topic_id = topic_id_of(msg, forum)
    topic_title = ""
    if topic_id is not None:
        topic_title = _topics.get((chat_id, topic_id), "")
        if not topic_title:
            await refresh_topics(_user or client, chat_id)
            topic_title = _topics.get((chat_id, topic_id), "")
        if not topic_title:
            topic_title = await _title_from_root(client, chat_id, topic_id)
    return _chat_titles.get(chat_id, ""), topic_id, topic_title


# ---------------- messages -> rows ----------------
def video_info(msg, chat_id, chat_title="", topic_id=None, topic_title=""):
    """Dict describing the video in this message, or None if it has no video."""
    doc = getattr(msg, "document", None)
    if not doc or not getattr(doc, "size", 0):
        return None
    mime = (doc.mime_type or "").lower()
    file_name, duration, has_video_attr = None, 0, False
    for attr in doc.attributes:
        if isinstance(attr, DocumentAttributeAnimated):
            return None  # GIFs are not videos
        if isinstance(attr, DocumentAttributeFilename):
            file_name = attr.file_name
        if isinstance(attr, DocumentAttributeVideo):
            has_video_attr = True
            duration = int(attr.duration or 0)
    if not (mime.startswith("video/") or has_video_attr):
        return None
    if not mime.startswith("video/"):
        mime = "video/mp4"
    title, tags = make_meta(msg.message or "", file_name)
    for name in (chat_title, topic_title):      # automatic tags: #group_name and #topic_name
        tag = slug(name)
        if tag and tag not in tags:
            tags.append(tag)
    size = int(doc.size)
    return {
        "chat_id": chat_id,
        "msg_id": msg.id,
        "title": title,
        "hashtags": tags,
        "search_text": make_search_text(title, file_name, tags, extra=[chat_title, topic_title]),
        "mime": mime,
        "size": size,
        "duration": duration,
        "posted_at": msg.date,
        "fp": make_fp(title, size),
        "topic_id": topic_id,
        "topic_title": topic_title,
    }


IMAGE_MIMES = ("image/jpeg", "image/png", "image/webp")


def _has_image_or_file(msg):
    # MessageMediaPhoto only: pictures from link previews are not indexed
    return bool(getattr(msg, "document", None)) or isinstance(getattr(msg, "media", None), MessageMediaPhoto)


def image_info(msg, chat_id, chat_title="", topic_id=None, topic_title=""):
    """Same kind of dict as video_info, for a photo or an image sent as a file."""
    if not config.INDEX_IMAGES:
        return None
    file_name = None
    if isinstance(getattr(msg, "media", None), MessageMediaPhoto) and msg.photo:
        media, mime = msg.photo, "image/jpeg"
        size = max((getattr(s, "size", 0) or max(getattr(s, "sizes", [0])) for s in media.sizes), default=0)
    else:
        media = getattr(msg, "document", None)
        mime = (getattr(media, "mime_type", "") or "").lower()
        if mime not in IMAGE_MIMES:
            return None
        for attr in media.attributes:
            if isinstance(attr, (DocumentAttributeSticker, DocumentAttributeAnimated)):
                return None
            if isinstance(attr, DocumentAttributeFilename):
                file_name = attr.file_name
        size = int(media.size)
    title, tags = make_meta(msg.message or "", file_name)
    for name in (chat_title, topic_title):
        tag = slug(name)
        if tag and tag not in tags:
            tags.append(tag)
    return {"chat_id": chat_id, "msg_id": msg.id, "title": title, "hashtags": tags,
            "search_text": make_search_text(title, file_name, tags, extra=[chat_title, topic_title]),
            "mime": mime, "size": size, "duration": 0, "posted_at": msg.date,
            "fp": f"img{media.id}",     # many photos share a title and size, so only the same file is a duplicate
            "topic_id": topic_id, "topic_title": topic_title}


def media_info(msg, chat_id, chat_title="", topic_id=None, topic_title=""):
    return (video_info(msg, chat_id, chat_title, topic_id, topic_title)
            or image_info(msg, chat_id, chat_title, topic_id, topic_title))


async def index_message(msg, chat_id, client):
    """Live indexing of one message. Returns True if a new video was saved."""
    if not _has_image_or_file(msg):
        return False
    chat_title, topic_id, topic_title = await context_for(client, msg, chat_id)
    info = media_info(msg, chat_id, chat_title, topic_id, topic_title)
    return bool(info) and await db.add_videos([info]) == 1


async def _scan(user, chat_id, column, flt, start_id, update, on_flush):
    scanned = added = since = 0
    batch, last_id = [], start_id

    async def flush():
        nonlocal added, batch, since
        if batch:
            added += await db.add_videos(batch, update=update)
            batch = []
        since = 0
        await db.set_checkpoint(chat_id, column, last_id)   # progress is saved only after the data is
        await on_flush(scanned, added)

    # oldest to newest, starting right after the last saved position
    async for msg in user.iter_messages(chat_id, filter=flt, reverse=True, offset_id=start_id):
        scanned += 1
        since += 1
        last_id = msg.id
        if _has_image_or_file(msg):
            chat_title, topic_id, topic_title = await context_for(user, msg, chat_id)
            info = media_info(msg, chat_id, chat_title, topic_id, topic_title)
            if info:
                batch.append(info)
        if len(batch) >= BATCH or since >= CHECKPOINT_EVERY:
            await flush()
    await flush()
    return scanned, added


async def backfill(user, chat_id, progress=None, update=False):
    """Scan a chat's history with the user account.

    It remembers its position in the database, so after a restart or /stop it continues
    where it stopped, and running it again later only reads messages posted since.
    update=True (used by /reindex, after resetting the position) refreshes existing rows.
    Returns (messages_scanned, new_videos).
    """
    await refresh_topics(user, chat_id, force=True)     # topic titles are needed for the search words
    cps = await db.get_checkpoints(chat_id)
    total_scanned = total_added = 0
    for column, flt in (("cp_video", InputMessagesFilterVideo), ("cp_doc", InputMessagesFilterDocument),
                        ("cp_photo", InputMessagesFilterPhotos)):
        if column == "cp_photo" and not config.INDEX_IMAGES:
            continue
        base_s, base_a = total_scanned, total_added

        async def on_flush(scanned, added, base_s=base_s, base_a=base_a):
            if progress:
                await progress(base_s + scanned, base_a + added)

        s, a = await _scan(user, chat_id, column, flt, cps[column], update, on_flush)
        total_scanned += s
        total_added += a
    return total_scanned, total_added
