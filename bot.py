"""Entry point for Render: inline video search bot."""
import asyncio
import logging
import sys

from telethon import TelegramClient
from telethon.sessions import StringSession

import config  # exits with a clear message if a variable is missing
import commands
import db
import deep
import deepcmds
import features
import indexer
import mirror
import inline
import web

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stdout)
log = logging.getLogger("main")


async def main():
    runner = await web.start()  # open the port first so Render sees the service as alive
    try:
        await db.init()
        await indexer.load_state()

        bot = TelegramClient(StringSession(), config.API_ID, config.API_HASH)
        await bot.start(bot_token=config.BOT_TOKEN)
        me = await bot.get_me()

        # Optional: a user account, used only to read old messages (/index).
        user = None
        if config.SESSION_STRING:
            try:
                user = TelegramClient(StringSession(config.SESSION_STRING), config.API_ID, config.API_HASH,
                                      flood_sleep_threshold=120)
                await user.connect()
                if not await user.is_user_authorized():
                    log.warning("SESSION_STRING is not valid: /index is disabled. Create a new one.")
                    await user.disconnect()
                    user = None
                else:
                    await user.get_dialogs(limit=None)
            except Exception as exc:  # noqa: BLE001
                log.warning("User session failed (%s): /index is disabled.", exc)
                user = None

        indexer.set_user(user)
        state = {"chat_ids": await db.chat_ids(), "jobs": {}, "deep_auto": await db.deep_auto_chats()}
        inline.register(bot)
        resume_jobs = commands.register(bot, user, state, me.username)
        deepcmds.register(bot, user, state, me.username)
        features.register(bot, state)
        await features.reapply_tags()
        state["upkeep_task"] = asyncio.create_task(features.upkeep(bot))
        state["mirror_task"] = asyncio.create_task(mirror.worker(bot))
        state["deep_task"] = asyncio.create_task(deep.worker(bot, user))   # scene queue, runs in the background

        log.info("Ready as @%s, searching %s chats, old-video indexing %s",
                 me.username, len(state["chat_ids"]), "on" if user else "off")
        if config.LOG_CHANNEL_ID:
            try:
                await bot.send_message(config.LOG_CHANNEL_ID, f"@{me.username} started ({len(state['chat_ids'])} chats).")
            except Exception as exc:  # noqa: BLE001
                log.warning("Could not post to LOG_CHANNEL_ID: %s", exc)

        state["repair_task"] = asyncio.create_task(indexer.repair_titles())
        await resume_jobs()
        await bot.run_until_disconnected()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception:
        log.exception("Fatal error")
        sys.exit(1)
