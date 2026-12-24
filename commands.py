"""Bot commands in private chat, live indexing of new videos, and resumable index jobs."""
import asyncio
import logging
import re
import time

from telethon import events
from telethon import utils as tl_utils
from telethon.tl.types import Chat, MessageService, UpdateNewChannelMessage

import config
import db
import deep
import features
import indexer
import inline
from utils import fmt_size, slug, media_of

log = logging.getLogger("commands")

HELP_ADMIN = (
    "Inline video search\n\n"
    "Type @{username} followed by words in any chat. Only videos containing all the words (as whole words) are shown.\n"
    "  #tag      exact hashtag, e.g. #hindi or #notitle (videos without a title)\n"
    "  word*     words starting with 'word'\n"
    "  Group names and topic names also work, as words or as tags: #group_name, #topic_name\n\n"
    "Admin commands:\n"
    "/add <id or @username> - search inside this chat (the bot must be a member/admin there)\n"
    "/chats - chats being searched, with their automatic #group tags\n"
    "/retag - fix missing group names and rebuild the #group tags of all chats\n"
    "/title <id> <name> - set the name (and #tag) of a group yourself\n"
    "/remove <id> - stop searching a chat and delete its videos from the index\n"
    "/index [id] - load OLD videos; continues where it stopped (needs SESSION_STRING)\n"
    "/reindex [id] - rescan from the start and refresh titles/hashtags\n"
    "/stop - stop running index jobs\n"
    "/check - test whether the bot can read each chat\n"
    "/dedupe - delete duplicate videos (same title and size, even across chats)\n"
    "/dialogs - list chats of the SESSION_STRING account\n"
    "/topics [id] - topics found in your supergroups, with their #tags\n"
    "/stats - totals\n"
    "Scenes (speech + what happens, with timestamps; needs GEMINI_API_KEY):\n"
    "/deep - reply to a video with this to index its scenes (also: /deep words)\n"
    "/deepchat <id> [n] - scene-index the n newest videos of a chat\n"
    "/deepauto on|off [id] - scene-index new videos automatically\n"
    "/deepstatus, /deeppause, /deepresume\n"
    "/scene <words> - get the video at the matching moment\n"
    "/mode grid|list - how results look"
)
HELP_USER = ("Type @{username} followed by words in any chat to search videos.\n"
             "/scene <words> - get the video at the matching moment\n"
             "#tag = exact hashtag, word* = words starting with 'word'.\n"
             "/mode grid|list - how results look")
NEEDS_SESSION = "This needs SESSION_STRING (a user account that is a member of the chat). Add it in Render > Environment."


def register(bot, user, state, username):
    """user: optional second client (user account) used only for scanning old messages.
    Returns an async function that resumes index jobs interrupted by a restart."""

    def is_admin(event):
        return event.sender_id in config.ADMIN_IDS

    def help_text(event):
        return (HELP_ADMIN if is_admin(event) else HELP_USER).format(username=username) + features.HELP

    async def tell_admins(text):
        for admin in config.ADMIN_IDS:
            try:
                await bot.send_message(admin, text)
            except Exception:  # noqa: BLE001
                pass

    async def read_title(chat_id):
        try:
            return tl_utils.get_display_name(await (user or bot).get_entity(chat_id)) or ""
        except Exception:  # noqa: BLE001
            return ""

    async def ensure_added(chat_id):
        """A chat that is indexed without /add would have no name (and no #group tag): add it properly."""
        if chat_id in state["chat_ids"]:
            return
        title = await read_title(chat_id)
        await db.add_chat(chat_id, title)
        indexer.set_chat_title(chat_id, title)
        state["chat_ids"].add(chat_id)
        if title:
            await db.apply_chat_title(chat_id, title)

    # ---------- live indexing: every new video posted in an added chat ----------
    @bot.on(events.NewMessage(func=lambda e: e.chat_id in state["chat_ids"]))
    async def on_new_message(event):
        try:
            if await indexer.index_message(event.message, event.chat_id, bot):
                log.info("Indexed new video %s/%s", event.chat_id, event.message.id)
                if event.chat_id in state.get("deep_auto", ()) and deep.enabled():
                    row = await db.video_row_by_msg(event.chat_id, event.message.id)
                    if row and not row["mime"].startswith("image/") and await db.enqueue_deep([row["id"]]):
                        deep.wake()
        except Exception:  # noqa: BLE001
            log.exception("Live indexing failed")

    # NewMessage skips service messages, so topic create/rename needs the raw update
    @bot.on(events.Raw(types=UpdateNewChannelMessage))
    async def on_topic_change(update):
        try:
            msg = update.message
            if not isinstance(msg, MessageService):
                return
            chat_id = tl_utils.get_peer_id(msg.peer_id)
            if chat_id in state["chat_ids"]:
                await indexer.handle_topic_service(msg, chat_id)
        except Exception:  # noqa: BLE001
            log.exception("Topic update failed")

    @bot.on(events.MessageDeleted(func=lambda e: e.chat_id in state["chat_ids"]))
    async def on_deleted(event):
        try:
            await db.delete_messages(event.chat_id, event.deleted_ids)
        except Exception:  # noqa: BLE001
            log.exception("Delete sync failed")

    # ---------- start / help / mode ----------
    @bot.on(events.NewMessage(pattern=r"^/start(@\w+)?(?:\s+(\w+))?$", func=lambda e: e.is_private))
    async def start_cmd(event):
        param = (event.pattern_match.group(2) or "").lower()
        if not inline.allowed(event.sender_id):
            await event.respond("This bot is private.")
            return
        if param in ("grid", "list"):
            await inline.set_grid(event.sender_id, param == "grid")
            await event.respond(f"Done: results will show as a {param}. Go back to your chat and search again.")
            return
        await event.respond(help_text(event))

    @bot.on(events.NewMessage(pattern=r"^/help(@\w+)?$", func=lambda e: e.is_private))
    async def help_cmd(event):
        if inline.allowed(event.sender_id):
            await event.respond(help_text(event))

    @bot.on(events.NewMessage(pattern=r"^/mode(@\w+)?\s+(grid|list)$", func=lambda e: e.is_private))
    async def mode_cmd(event):
        if not inline.allowed(event.sender_id):
            return
        mode = event.pattern_match.group(2)
        await inline.set_grid(event.sender_id, mode == "grid")
        await event.respond(f"Done: results will show as a {mode}.")

    # ---------- admin: chats ----------
    @bot.on(events.NewMessage(pattern=r"^/add(@\w+)?\s+(.+)$", func=lambda e: e.is_private))
    async def add_cmd(event):
        if not is_admin(event):
            return
        targets = [t for t in re.split(r"[\s,]+", event.pattern_match.group(2).strip()) if t]
        for arg in targets[:20]:
            await add_one(event, arg)

    async def add_one(event, arg):
        target = int(arg) if arg.lstrip("-").isdigit() else arg
        try:
            entity = await bot.get_entity(target)
            if isinstance(entity, Chat):
                await event.respond("That is a basic group. Convert it to a supergroup first, then /add it again.")
                return
            chat_id = tl_utils.get_peer_id(entity)
            title = tl_utils.get_display_name(entity)
        except Exception as exc:  # noqa: BLE001
            await event.respond(
                f"Could not open that chat: {exc}\n"
                "Add the bot to the group/channel first (as admin), then try again. "
                "Use the full ID like -1001234567890.")
            return
        previous = {r["chat_id"]: r["title"] for r in await db.list_chats()}.get(chat_id)
        await db.add_chat(chat_id, title)
        indexer.set_chat_title(chat_id, title)
        state["chat_ids"].add(chat_id)
        await db.apply_chat_title(chat_id, title, previous)
        await indexer.refresh_topics(user or bot, chat_id, force=True)
        extra = f"Use /index {chat_id} to load old videos." if user else \
            "New videos are indexed automatically. (Old videos need SESSION_STRING and /index.)"
        await event.respond(f"Added: {title} ({chat_id})\n{extra}")

    @bot.on(events.NewMessage(pattern=r"^/migrate(@\w+)?$", func=lambda e: e.is_private))
    async def migrate_cmd(event):
        if not is_admin(event):
            return
        if not config.MONGODB_URL:
            await event.respond("Set MONGODB_URL first.")
            return
        if state.get("migrating"):
            await event.respond("A migration is already running.")
            return
        state["migrating"] = True
        await event.respond("Migration started...")
        try:
            import migrate
            result = await migrate.run(event.respond)
            state["chat_ids"].update(await db.chat_ids())
            await indexer.load_state()
            await event.respond(result)
        except Exception as exc:  # noqa: BLE001
            log.exception("Migration failed")
            await event.respond(f"Migration stopped: {type(exc).__name__}: {str(exc)[:300]}\n"
                                "Fix it and send /migrate again.")
        finally:
            state["migrating"] = False

    @bot.on(events.NewMessage(pattern=r"^/chats(@\w+)?$", func=lambda e: e.is_private))
    async def chats_cmd(event):
        if not is_admin(event):
            return
        rows = await db.list_chats()
        lines = []
        for r in rows:
            tag = f"#{slug(r['title'])}" if slug(r["title"]) else "NO NAME, send /retag"
            lines.append(f"{r['title'] or '(no name)'} — {r['chat_id']} — {r['videos']} videos — {tag}"
                         + (" — indexing" if r["indexing"] else ""))
        orphans = await db.orphan_chats()
        if orphans:
            lines.append("")
            lines.append("Videos from chats that are not added (no group tag): "
                         + ", ".join(str(c) for c in orphans) + ". Send /retag.")
        await event.respond("\n".join(lines) or "No chats yet. Use /add first.")

    @bot.on(events.NewMessage(pattern=r"^/retag(@\w+)?(\s+-?\d+)?$", func=lambda e: e.is_private))
    async def retag_cmd(event):
        """Reads every group's current name from Telegram and gives all its videos the #group tag."""
        if not is_admin(event):
            return
        existing = {r["chat_id"]: r["title"] for r in await db.list_chats()}
        only = event.pattern_match.group(2)
        ids = [int(only)] if only else sorted(set(existing) | set(await db.orphan_chats()))
        if not ids:
            await event.respond("No chats yet. Use /add first.")
            return
        lines = []
        for chat_id in ids:
            old = existing.get(chat_id)
            title = (await read_title(chat_id)) or old or ""
            if not slug(title):
                lines.append(f"✗ {chat_id}: no usable name found. Use /title {chat_id} <name>")
                continue
            await db.add_chat(chat_id, title)
            indexer.set_chat_title(chat_id, title)
            state["chat_ids"].add(chat_id)
            n = await db.apply_chat_title(chat_id, title, old)
            note = "" if chat_id in existing else " (was not added, now added)"
            lines.append(f"✓ {title} ({chat_id}): #{slug(title)} added to {n} videos{note}")
        text = "\n".join(lines)
        for i in range(0, len(text), 3800):
            await event.respond(text[i:i + 3800])

    @bot.on(events.NewMessage(pattern=r"^/title(@\w+)?\s+(-?\d+)\s+(.+)$", func=lambda e: e.is_private))
    async def title_cmd(event):
        if not is_admin(event):
            return
        chat_id, name = int(event.pattern_match.group(2)), event.pattern_match.group(3).strip()
        if not slug(name):
            await event.respond("The name needs at least one letter or digit.")
            return
        old = {r["chat_id"]: r["title"] for r in await db.list_chats()}.get(chat_id)
        await db.add_chat(chat_id, name)
        indexer.set_chat_title(chat_id, name)
        state["chat_ids"].add(chat_id)
        n = await db.apply_chat_title(chat_id, name, old)
        await event.respond(f"Group name set to {name}. Tag: #{slug(name)} (added to {n} videos).")

    @bot.on(events.NewMessage(pattern=r"^/remove(@\w+)?\s+(-?\d+)$", func=lambda e: e.is_private))
    async def remove_cmd(event):
        if not is_admin(event):
            return
        chat_id = int(event.pattern_match.group(2))
        job = state["jobs"].pop(chat_id, None)
        if job:
            job.cancel()
        deleted = await db.remove_chat(chat_id)
        state["chat_ids"].discard(chat_id)
        await event.respond(f"Removed chat {chat_id} and {deleted} videos from the index.")

    @bot.on(events.NewMessage(pattern=r"^/topics(@\w+)?(\s+-?\d+)?$", func=lambda e: e.is_private))
    async def topics_cmd(event):
        """Topics (and their #tags) found in each forum supergroup."""
        if not is_admin(event):
            return
        arg = event.pattern_match.group(2)
        chats = [int(arg)] if arg else [r["chat_id"] for r in await db.list_chats()]
        lines = []
        for chat_id in chats:
            rows = [r for r in await db.topic_stats(chat_id) if r["topic"]]
            if rows:
                lines.append(f"{chat_id}:")
                lines += [f"  {r['topic']} — {r['n']} videos — #{slug(r['topic'])}" for r in rows]
        text = "\n".join(lines) or ("No topics found. Run /reindex on a supergroup that has topics enabled "
                                    "(needs SESSION_STRING).")
        for i in range(0, len(text), 3800):
            await event.respond(text[i:i + 3800])

    @bot.on(events.NewMessage(pattern=r"^/stats(@\w+)?$", func=lambda e: e.is_private))
    async def stats_cmd(event):
        if not is_admin(event):
            return
        s = await db.stats()
        line, _ = await features.storage_line()
        used = await db.kv_get("mirror_count") or {}
        today = used.get("n", 0) if used.get("day") == time.strftime("%Y-%m-%d", time.gmtime()) else 0
        await event.respond(f"{s['videos']} videos in {s['chats']} chats, {fmt_size(s['bytes'])} total.\n{line}\n"
                            f"Forwarded to mirror today: {today}/{config.MIRROR_DAILY_LIMIT}")

    @bot.on(events.NewMessage(pattern=r"^/check(@\w+)?(\s+-?\d+)?$", func=lambda e: e.is_private))
    async def check_cmd(event):
        """For every added chat: can the bot open it, is it a member/admin, can it load videos?"""
        if not is_admin(event):
            return
        rows = [dict(r) for r in await db.list_chats()]
        rows += [{"chat_id": c, "title": "(not added)"} for c in await db.orphan_chats()]
        only = event.pattern_match.group(2)
        if only:
            rows = [r for r in rows if r["chat_id"] == int(only)] or [{"chat_id": int(only), "title": "(unknown)"}]
        if not rows:
            await event.respond("No chats yet. Use /add first.")
            return
        await event.respond(f"Checking {len(rows)} chat(s) as @{username}...")
        lines = []
        for r in rows:
            cid, name = r["chat_id"], f"{r['title'] or '(no name)'} [{r['chat_id']}]"
            try:
                peer = await bot.get_input_entity(cid)
            except Exception as exc:  # noqa: BLE001
                lines.append(f"✗ {name} ({cid}): cannot open ({type(exc).__name__})")
                continue
            try:
                perm = await bot.get_permissions(peer, "me")
                status = "admin" if perm.is_admin else "member, not admin"
            except Exception as exc:  # noqa: BLE001
                kind = type(exc).__name__
                status = "NOT a member" if "NotParticipant" in kind else f"status unknown ({kind})"
            sample = await db.sample_msg_ids(cid, 5)
            if not sample:
                lines.append(f"• {name}: {status}, no videos indexed yet")
                continue
            try:
                msgs = await bot.get_messages(peer, ids=sample)
                ok = sum(1 for m in msgs if media_of(m))
                missing = sum(1 for m in msgs if m is None)
                hint = " -> make the bot ADMIN here" if (not ok and "admin" not in status.replace("not admin", "")) else ""
                lines.append(f"{'✓' if ok else '✗'} {name}: {status}, {ok}/{len(sample)} sample videos load "
                             f"(not found: {missing}){hint}")
            except Exception as exc:  # noqa: BLE001
                lines.append(f"✗ {name}: {status}, loading failed ({type(exc).__name__}: {str(exc)[:80]})")
        text = "\n".join(lines)
        for i in range(0, len(text), 3800):
            await event.respond(text[i:i + 3800])

    @bot.on(events.NewMessage(pattern=r"^/dedupe(@\w+)?$", func=lambda e: e.is_private))
    async def dedupe_cmd(event):
        if not is_admin(event):
            return
        removed = await db.dedupe()
        await event.respond(f"Removed {removed} duplicate videos (kept the oldest copy of each).")

    # ---------- admin: old videos (needs the optional user session) ----------
    @bot.on(events.NewMessage(pattern=r"^/dialogs(@\w+)?$", func=lambda e: e.is_private))
    async def dialogs_cmd(event):
        if not is_admin(event):
            return
        if not user:
            await event.respond(NEEDS_SESSION)
            return
        lines = []
        async for d in user.iter_dialogs(limit=300):
            if d.is_group or d.is_channel:
                lines.append(f"{d.name} — {d.id}")
        text = "\n".join(lines) or "No groups or channels found."
        for i in range(0, len(text), 3800):
            await event.respond(text[i:i + 3800])

    def launch(targets, update, send, edit):
        """Run an index job in the background. Progress is saved in the database, so a restart
        (or /stop) never loses it: the job picks up where it stopped."""
        async def run():
            total = 0
            current = None
            try:
                for chat_id in targets:
                    current = chat_id
                    await db.set_indexing(chat_id, True)
                    last_edit = 0.0

                    async def progress(scanned, added, cid=chat_id):
                        nonlocal last_edit
                        if time.time() - last_edit >= 5:
                            last_edit = time.time()
                            await edit(f"Chat {cid}: scanned {scanned}, new videos {added}...")

                    _, added = await indexer.backfill(user, chat_id, progress, update=update)
                    total += added
                    await db.set_indexing(chat_id, False)
                await features.reapply_tags()
                await send(f"Done. {total} new videos added.")
            except asyncio.CancelledError:
                await send(f"Stopped. {total} new videos added in this run. /index continues from here.")
                raise
            except Exception as exc:  # noqa: BLE001
                log.exception("Backfill failed")
                if current is not None:
                    await db.set_indexing(current, False)
                await send(f"Indexing failed: {exc}")
            finally:
                for chat_id in targets:
                    state["jobs"].pop(chat_id, None)

        task = asyncio.create_task(run())
        for chat_id in targets:
            state["jobs"][chat_id] = task

    async def start_job(event, update):
        if not user:
            await event.respond(NEEDS_SESSION)
            return
        arg = event.pattern_match.group(2)
        targets = [int(arg)] if arg else [r["chat_id"] for r in await db.list_chats()]
        if not targets:
            await event.respond("No chats yet. Use /add first.")
            return
        if any(t in state["jobs"] for t in targets):
            await event.respond("An index job is already running. Use /stop first.")
            return
        for chat_id in targets:
            await ensure_added(chat_id)
        if update:
            for chat_id in targets:
                await db.reset_checkpoints(chat_id)
        status = await event.respond(
            f"{'Re-indexing' if update else 'Indexing'} {len(targets)} chat(s)... "
            "Progress is saved, so it can be stopped and continued any time.")
        launch(targets, update, status.respond, status.edit)

    @bot.on(events.NewMessage(pattern=r"^/index(@\w+)?(\s+-?\d+)?$", func=lambda e: e.is_private))
    async def index_cmd(event):
        if is_admin(event):
            await start_job(event, update=False)

    @bot.on(events.NewMessage(pattern=r"^/reindex(@\w+)?(\s+-?\d+)?$", func=lambda e: e.is_private))
    async def reindex_cmd(event):
        if is_admin(event):
            await start_job(event, update=True)

    @bot.on(events.NewMessage(pattern=r"^/stop(@\w+)?$", func=lambda e: e.is_private))
    async def stop_cmd(event):
        if not is_admin(event):
            return
        tasks = set(state["jobs"].values())
        for chat_id in list(state["jobs"]):
            await db.set_indexing(chat_id, False)
        for t in tasks:
            t.cancel()
        state["jobs"].clear()
        await event.respond(f"Stopped {len(tasks)} job(s).")

    async def resume_jobs():
        """After a restart: continue index jobs that were interrupted."""
        pending = await db.indexing_chats()
        if not pending:
            return
        if not user:
            log.warning("Interrupted index jobs found but SESSION_STRING is not available")
            return
        await tell_admins(f"Restarted. Continuing the interrupted index of {len(pending)} chat(s).")

        async def noop(text):
            pass

        launch(pending, False, tell_admins, noop)

    return resume_jobs
