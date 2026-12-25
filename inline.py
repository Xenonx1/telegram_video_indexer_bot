"""Inline mode: type @yourbot words in any chat and pick a video."""
import asyncio
import logging
import time
from collections import defaultdict

from telethon import Button, errors, events, types
from telethon import utils as tl_utils
from telethon.tl import functions

import config
import db
import features
import mirror
from utils import fmt_dur, fmt_size, fmt_ts, media_of, seg_summary, slug, split_image_query

log = logging.getLogger("inline")

PAGE = 30            # results per page (Telegram allows up to 50)
DOC_TTL = 600        # seconds a fresh document reference is reused
FETCH_TIMEOUT = 8    # seconds to wait for Telegram before answering with what we have

_doc_cache = {}      # (chat_id, msg_id) -> (time, InputDocument, streamable)
_peer_cache = {}     # chat_id -> input peer
_grid_cache = {}     # user_id -> bool
_fresh_tried = {}    # chat_id -> time of the last forced re-resolve
_bad = {}            # chat_id -> (time, reason) for chats that could not be read recently
BAD_TTL = 120        # seconds a failing chat is skipped, to avoid Telegram flood waits


async def _peer(bot, chat_id, fresh):
    """Input peer of a chat. fresh=True asks Telegram again instead of trusting what was cached
    (for example from before the bot became admin)."""
    if not fresh and chat_id in _peer_cache:
        return _peer_cache[chat_id]
    if fresh:
        real_id, _ = tl_utils.resolve_id(chat_id)
        res = await bot(functions.channels.GetChannelsRequest([types.InputChannel(real_id, 0)]))
        peer = tl_utils.get_input_peer(res.chats[0])
    else:
        peer = await bot.get_input_entity(chat_id)
    _peer_cache[chat_id] = peer
    return peer


def allowed(user_id):
    return config.PUBLIC_INLINE or user_id in config.ADMIN_IDS


async def get_grid(user_id):
    if user_id not in _grid_cache:
        _grid_cache[user_id] = await db.get_grid(user_id)
    return _grid_cache[user_id]


async def set_grid(user_id, grid):
    _grid_cache[user_id] = grid
    await db.set_grid(user_id, grid)


def _is_streamable(document):
    """Telegram only accepts the 'video' inline type for videos flagged as streamable."""
    return any(isinstance(a, types.DocumentAttributeVideo) and getattr(a, "supports_streaming", False)
               for a in getattr(document, "attributes", []))


async def _fresh_documents(bot, rows, found, problems):
    """The bot fetches each video message itself, so the file reference is valid for the bot.
    Fills found {video_id: (InputDocument, streamable)} and problems {chat_id: short reason}."""
    now = time.time()
    need = defaultdict(list)
    for r in rows:
        hit = _doc_cache.get((r["chat_id"], r["msg_id"]))
        if hit and now - hit[0] < DOC_TTL:
            found[r["id"]] = (hit[1], hit[2])
        else:
            need[r["chat_id"]].append(r)

    async def fetch(chat_id, items):
        bad = _bad.get(chat_id)
        if bad and time.time() - bad[0] < BAD_TTL:
            problems[chat_id] = bad[1]
            return
        ids = [i["msg_id"] for i in items]
        msgs = []
        for fresh in (False, True):
            if fresh and now - _fresh_tried.get(chat_id, 0) < 300:
                break                       # re-resolve a failing chat at most every 5 minutes
            if fresh:
                _fresh_tried[chat_id] = now
            try:
                peer = await _peer(bot, chat_id, fresh)
                msgs = await bot.get_messages(peer, ids=ids)
            except Exception as exc:  # noqa: BLE001
                log.warning("Cannot read chat %s (is this bot a member/admin there?): %s: %s",
                            chat_id, type(exc).__name__, exc)
                _peer_cache.pop(chat_id, None)
                problems[chat_id] = type(exc).__name__.replace("Error", "")
                _bad[chat_id] = (time.time(), problems[chat_id])
                return
            if any(media_of(m) for m in msgs):
                break
        msgs = await mirror.fill(bot, chat_id, ids, msgs)
        gone = []
        any_ok = any(media_of(m) for m in msgs)
        for item, msg in zip(items, msgs):
            media = media_of(msg)
            if media:
                photo = isinstance(media, types.Photo)
                doc = tl_utils.get_input_photo(media) if photo else tl_utils.get_input_document(media)
                streamable = not photo and _is_streamable(media)
                _doc_cache[(chat_id, item["msg_id"])] = (time.time(), doc, streamable)
                found[item["id"]] = (doc, streamable)
            elif any_ok:
                gone.append(item)
        if gone:
            # "not found" by the bot does not prove deletion, so confirm before removing from the index
            deleted = await mirror.really_gone(chat_id, [i["msg_id"] for i in gone])
            drop = [i["id"] for i in gone if i["msg_id"] in deleted]
            if drop:
                await db.delete_by_ids(drop)
        if not any_ok:
            log.warning("Chat %s: the chat opened but none of %s video messages were found "
                        "(bot not admin / privacy mode, or messages deleted)", chat_id, len(items))
            problems[chat_id] = "messages not found"
            if not config.MIRROR_CHANNEL_ID:    # with a mirror, copies may appear at any moment
                _bad[chat_id] = (time.time(), problems[chat_id])
        else:
            _bad.pop(chat_id, None)

    await asyncio.gather(*(fetch(c, items) for c, items in need.items()))
    if len(_doc_cache) > 3000:
        _doc_cache.clear()


def _description(row, segs=()):
    auto = {slug(row["chat_title"] or ""), slug(row["topic_title"] or "")}    # group/topic tags are shown as names
    tags = " ".join("#" + t for t in [t for t in row["hashtags"] if t not in auto][:3])
    where = row["chat_title"] or ""
    if row["topic_title"]:
        where = f"{where} / {row['topic_title']}" if where else row["topic_title"]
    scene = f"{fmt_ts(segs[0]['start_sec'])}\u2013{fmt_ts(segs[0]['end_sec'])} {seg_summary(segs[0], 110)}" if segs else ""
    parts = [scene, fmt_dur(row["duration"]), fmt_size(row["size"]), where, tags]
    return " \u00b7 ".join(p for p in parts if p)


def _caption(row, segs):
    """Text sent with the video. Telegram makes the MM:SS timestamps tappable (the video jumps there)."""
    lines = [row["title"]] + [f"{fmt_ts(g['start_sec'])}\u2013{fmt_ts(g['end_sec'])} {seg_summary(g, 160)}" for g in segs[:3]]
    return "\n".join(lines)[:1000]


def _notice(title, text):
    return types.InputBotInlineResult(
        id="notice", type="article", title=title, description=text,
        send_message=types.InputBotInlineMessageText(message=f"{title}\n{text}", no_webpage=True))


def _video_results(rows, found, force_file, segs=None, buttons=None):
    segs = segs or {}
    results = []
    for r in rows:
        hit = found.get(r["id"])
        if hit is None:
            continue
        doc, streamable = hit
        if isinstance(doc, types.InputPhoto):
            results.append(types.InputBotInlineResultPhoto(
                id=f"v{r['id']}", type="photo", photo=doc,
                send_message=types.InputBotInlineMessageMediaAuto(message=r["title"][:1000], entities=None,
                    reply_markup=buttons(r["id"]) if buttons else None)))
            continue
        results.append(types.InputBotInlineResultDocument(
            id=f"v{r['id']}",
            type="video" if streamable and not force_file else "file",
            document=doc,
            send_message=types.InputBotInlineMessageMediaAuto(message=_caption(r, segs.get(r["id"], [])), entities=None,
                reply_markup=buttons(r["id"]) if buttons else None),
            title=r["title"],
            description=_description(r, segs.get(r["id"], [])),
        ))
    return results


def register(bot):
    @bot.on(events.InlineQuery())
    async def on_inline(event):
        try:
            await _answer(bot, event, event.sender_id)
            if allowed(event.sender_id) and not event.offset:
                features.remember_later(event.sender_id, event.text)
        except Exception:  # noqa: BLE001
            log.exception("Inline query %r failed", event.text)
            try:
                await event.answer([], cache_time=0, private=True,
                                   switch_pm="Error, tap to see help", switch_pm_param="help")
            except Exception:  # noqa: BLE001
                pass


async def _answer(bot, event, user_id):
    if not allowed(user_id):
        await event.answer([], cache_time=300, private=True,
                           switch_pm="This bot is private", switch_pm_param="private")
        return
    try:
        offset = max(int(event.offset or 0), 0)
    except ValueError:
        offset = 0

    rows, more = await features.search(user_id, event.text, PAGE, offset)
    segs = await db.matching_segments([r["id"] for r in rows], features.words_only(event.text))
    found, problems = {}, {}
    try:
        await asyncio.wait_for(_fresh_documents(bot, rows, found, problems), FETCH_TIMEOUT)
    except asyncio.TimeoutError:
        log.warning("Telegram was slow for query %r, answering with %s of %s results", event.text, len(found), len(rows))
    grid = await get_grid(user_id)

    notice_only = False
    def similar_button(video_id):
        return bot.build_reply_markup([[Button.switch_inline("Similar", f"similar:{video_id}", same_peer=True)]])

    results = _video_results(rows, found, force_file=False, segs=segs, buttons=similar_button)
    if rows and not results and user_id in config.ADMIN_IDS:
        reasons = {}
        for r in rows:
            if r["chat_id"] in problems:
                reasons[r["chat_id"]] = f"{r['chat_title'] or 'chat'} [{r['chat_id']}] ({problems[r['chat_id']]})"
        if reasons:
            results = [_notice(
                f"{len(rows)} matches, but their videos can't be loaded",
                "; ".join(reasons.values()) + ". Make the bot ADMIN in these chats. Send /check to the bot.")]
            notice_only = True
            log.warning("Query %r: %s matches but cannot load from: %s", event.text, len(rows), list(reasons.values()))

    switch_text = "Switch to list view" if grid else "Switch to grid view"

    async def send(res, gallery):
        await event.answer(
            res,
            cache_time=5,
            private=True,
            gallery=gallery,
            next_offset=str(offset + PAGE) if more and not notice_only else None,
            switch_pm=None if offset else switch_text,
            switch_pm_param="" if offset else ("list" if grid else "grid"),
        )

    try:
        await send(results, grid and not notice_only)
    except errors.RPCError as exc:
        # Telegram refused something in the list (for example a video type it does not accept).
        # Retry with plain file results in list layout, which it always accepts.
        log.warning("Telegram rejected the results for %r (%s); retrying as plain files", event.text, exc)
        plain = _video_results(rows, found, force_file=True, segs=segs)
        photos = [x for x in plain if isinstance(x, types.InputBotInlineResultPhoto)]
        # photos and files may be refused in one list: then show the photos
        await send(photos or plain, bool(photos))
