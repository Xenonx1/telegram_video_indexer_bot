"""Commands for scene indexing and for asking for a scene."""
import logging

from telethon import Button, errors, events, types
from telethon.tl import functions

import config
import db
import deep
import indexer
import inline
from utils import split_image_query, fmt_ts, msg_link, seg_summary

log = logging.getLogger("deepcmds")

NEED_KEY = "Scene indexing needs GEMINI_API_KEY. Add it in Render > Environment."


def caption_for(row, seg):
    text = row["title"]
    if seg:
        text += f"\n{fmt_ts(seg['start_sec'])}\u2013{fmt_ts(seg['end_sec'])} {seg_summary(seg, 300)}"
    return text[:1000]


async def send_video(bot, peer, doc, caption, start_sec, url=None):
    """Send the video so that it starts at start_sec. If this Telegram library/layer cannot set a start
    time, send the video with the timestamp in the caption (tapping it jumps there). Returns which."""
    buttons = [[Button.url(f"Open in group at {fmt_ts(start_sec)}", url)]] if url else None
    markup = bot.build_reply_markup(buttons) if buttons else None
    if start_sec > 0:
        try:
            media = types.InputMediaDocument(id=doc, video_timestamp=int(start_sec))
            await bot(functions.messages.SendMediaRequest(peer=peer, media=media, message=caption,
                                                          reply_markup=markup))
            return "starts at the time"
        except TypeError:
            pass                                    # this library version has no start-time field
        except errors.RPCError as exc:
            log.info("Telegram refused a start time (%s), sending with a timestamp caption", exc)
    await bot.send_file(peer, doc, caption=caption, buttons=buttons)
    return "timestamp in caption"


def register(bot, user, state, username):
    def is_admin(event):
        return event.sender_id in config.ADMIN_IDS

    async def queue(event, ids, force=False):
        queued = await db.enqueue_deep(ids, event.sender_id, force)
        deep.wake()
        left = len(ids) - queued
        await event.respond(f"Queued {queued} video(s) for scene indexing."
                            + (f" {left} were already queued or analysed (use /deep redo as a reply to redo one)." if left else "")
                            + "\nProgress: /deepstatus")

    # ---------- /deep : reply to a video, or words ----------
    @bot.on(events.NewMessage(pattern=r"^/deep(@\w+)?(?:\s+(.+))?$"))
    async def deep_cmd(event):
        if not is_admin(event):
            return
        if not deep.enabled():
            await event.respond(NEED_KEY)
            return
        arg = (event.pattern_match.group(2) or "").strip()
        if event.is_reply and arg.lower() in ("", "redo"):
            reply = await event.get_reply_message()
            info = indexer.video_info(reply, event.chat_id) if reply else None
            if not info:
                await event.respond("Reply to a video message.")
                return
            if event.chat_id not in state["chat_ids"]:
                await event.respond(f"Add this chat first: /add {event.chat_id}")
                return
            row = await db.video_row_by_msg(event.chat_id, reply.id)
            if not row:
                await indexer.index_message(reply, event.chat_id, bot)
                row = await db.video_row_by_msg(event.chat_id, reply.id) or await db.video_row_by_fp(info["fp"])
            if not row:
                await event.respond("I could not find or index that video.")
                return
            await queue(event, [row["id"]], force=arg.lower() == "redo")
            return
        if not arg:
            await event.respond("Reply to a video with /deep, or send /deep followed by words or a #tag "
                                f"(queues up to {config.DEEP_BATCH} matching videos).")
            return
        rows, _ = await db.search(split_image_query(arg)[1], config.DEEP_BATCH, 0)
        if not rows:
            await event.respond("No videos match that.")
            return
        await queue(event, [r["id"] for r in rows])

    @bot.on(events.NewMessage(pattern=r"^/deepchat(@\w+)?\s+(-?\d+)(?:\s+(\d{1,4}))?$", func=lambda e: e.is_private))
    async def deepchat_cmd(event):
        if not is_admin(event):
            return
        if not deep.enabled():
            await event.respond(NEED_KEY)
            return
        chat_id, count = int(event.pattern_match.group(2)), int(event.pattern_match.group(3) or config.DEEP_BATCH)
        ids = await db.unanalyzed_videos(chat_id, count)
        if not ids:
            await event.respond("Nothing to queue: every video of that chat is already queued or analysed.")
            return
        await queue(event, ids)

    @bot.on(events.NewMessage(pattern=r"^/deepauto(@\w+)?\s+(on|off)(?:\s+(-?\d+))?$", func=lambda e: e.is_private))
    async def deepauto_cmd(event):
        if not is_admin(event):
            return
        flag, chat = event.pattern_match.group(2) == "on", event.pattern_match.group(3)
        await db.set_deep_auto(int(chat) if chat else None, flag)
        state["deep_auto"] = await db.deep_auto_chats()
        where = f"chat {chat}" if chat else "all chats"
        await event.respond(f"New videos in {where} will {'now' if flag else 'no longer'} be scene-indexed automatically."
                            + ("" if deep.enabled() or not flag else "\n" + NEED_KEY))

    @bot.on(events.NewMessage(pattern=r"^/deepstatus(@\w+)?$", func=lambda e: e.is_private))
    async def deepstatus_cmd(event):
        if not is_admin(event):
            return
        counts = await db.deep_counts()
        cur = deep.status()
        lines = [f"{k}: {v}" for k, v in sorted(counts.items())] or ["Nothing queued yet."]
        if cur["current"]:
            row = await db.video_row(cur["current"])
            lines.append(f"Working on: {row['title'] if row else cur['current']}")
        if cur["paused"]:
            lines.append("PAUSED (/deepresume)")
        if not deep.enabled():
            lines.append(NEED_KEY)
        await event.respond("\n".join(lines))

    @bot.on(events.NewMessage(pattern=r"^/deeppause(@\w+)?$", func=lambda e: e.is_private))
    async def deeppause_cmd(event):
        if is_admin(event):
            deep.pause(True)
            await event.respond("Paused after the current video. /deepresume to continue.")

    @bot.on(events.NewMessage(pattern=r"^/deepresume(@\w+)?$", func=lambda e: e.is_private))
    async def deepresume_cmd(event):
        if is_admin(event):
            deep.pause(False)
            await event.respond("Resumed.")

    # ---------- /scene : ask for a moment, get the video at that time ----------
    @bot.on(events.NewMessage(pattern=r"^/scene(@\w+)?\s+(.+)$", func=lambda e: e.is_private))
    async def scene_cmd(event):
        if not inline.allowed(event.sender_id):
            return
        query = event.pattern_match.group(2).strip()
        rows, _ = await db.search(split_image_query(query)[1], 10, 0)
        if not rows:
            await event.respond("Nothing found.")
            return
        segs = await db.matching_segments([r["id"] for r in rows], query)
        pairs = [(r, (segs.get(r["id"]) or [None])[0]) for r in rows][:config.SCENE_MAX]
        found, problems = {}, {}
        await inline._fresh_documents(bot, [r for r, _ in pairs], found, problems)
        peer = await event.get_input_chat()
        sent = 0
        for row, seg in pairs:
            hit = found.get(row["id"])
            if not hit:
                continue
            start = seg["start_sec"] if seg else 0
            url = msg_link(row["chat_id"], row["msg_id"], None, start) if event.sender_id in config.ADMIN_IDS else ""
            try:
                await send_video(bot, peer, hit[0], caption_for(row, seg), start, url or None)
                sent += 1
            except Exception as exc:  # noqa: BLE001
                log.warning("Could not send video %s: %s: %s", row["id"], type(exc).__name__, exc)
        if not sent:
            await event.respond(f"Found {len(rows)} video(s) but could not load them. Send /check to see which chat has a problem.")
        elif not any(s for _, s in pairs):
            await event.respond("Those videos have no scene index yet, so they start from the beginning. "
                                "Reply /deep to a video to index its scenes.")
