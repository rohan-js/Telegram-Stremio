from asyncio import get_event_loop, sleep as asleep
import asyncio
import gc
import logging
from traceback import format_exc
from pyrogram import idle
from Backend import __version__, db
from Backend.helper.pinger import ping
from Backend.logger import LOGGER
from Backend.config import Telegram
from Backend.fastapi import server
from Backend.helper.pyro import restart_notification, setup_bot_commands
from Backend.helper.settings_manager import SettingsManager
from Backend.pyrofork.bot import Helper, StreamBot, USERBOT_CLIENT_INDEX, Userbot, build_userbot, client_dc_map, client_failures, client_avg_mbps, work_loads
from Backend.pyrofork.clients import initialize_clients
from Backend.helper.custom_dl import initialize_all_streamers
from Backend.pyrofork.plugins.channels import _load_channels_from_db
from Backend.helper.subscription_checker import subscription_checker_loop
from Backend.helper.link_checker import DeadLinkChecker
from Backend.helper.session_auth import get_active_session_string
from Backend.helper.torrent_downloads import TORRENT_DOWNLOAD_MANAGER
from Backend.helper.auto_catalog import (
    AUTO_CATALOG_FULL_REBUILD_ON_STARTUP,
    AUTO_CATALOG_ON_STARTUP,
    AUTO_SYNC_DELAY_SECONDS,
    start_auto_catalog_interval_loop,
    start_auto_catalog_sync_background,
)
from Backend.helper.iptv import (
    start_iptv_interval_loop,
    start_iptv_sync_background,
)
from Backend.helper.scan_manager import scan_manager, duplicate_manager
from Backend.fastapi.main import app
from Backend.helper.owner_alerts import schedule_owner_alert
from Backend.helper.production_ops import start_backup_loop


loop = get_event_loop()

async def start_telegram_services():
    startup_failures = 0
    first_attempt_at = None
    while True:
        try:
            await asyncio.wait_for(StreamBot.start(), timeout=Telegram.TELEGRAM_CLIENT_START_TIMEOUT_SEC)
            StreamBot.username = StreamBot.me.username
            LOGGER.info(f"Bot Client : [@{StreamBot.username}]")
            await asleep(1.2)

            await asyncio.wait_for(Helper.start(), timeout=Telegram.TELEGRAM_CLIENT_START_TIMEOUT_SEC)
            Helper.username = Helper.me.username
            LOGGER.info(f"Helper Bot Client : [@{Helper.username}]")
            await asleep(1.2)

            #----- Stored session (in-app login) takes precedence over the env fallback
            stored_session = await get_active_session_string()
            if stored_session:
                build_userbot(stored_session)
                LOGGER.info("Loaded Userbot session from encrypted storage.")

            if Userbot is not None:
                await asyncio.wait_for(Userbot.start(), timeout=Telegram.TELEGRAM_CLIENT_START_TIMEOUT_SEC)
                Userbot.username = Userbot.me.username
                try:
                    client_dc_map[USERBOT_CLIENT_INDEX] = await Userbot.storage.dc_id()
                except Exception:
                    client_dc_map[USERBOT_CLIENT_INDEX] = None
                work_loads[USERBOT_CLIENT_INDEX] = 0
                client_failures[USERBOT_CLIENT_INDEX] = 0
                client_avg_mbps[USERBOT_CLIENT_INDEX] = 0.0
                LOGGER.info(f"Userbot Client : [@{Userbot.username}]")
            else:
                LOGGER.info("Userbot not configured; Global Search disabled.")
            await asleep(1.2)

            LOGGER.info("Initializing Multi Clients...")
            await initialize_clients()
            initialize_all_streamers()
            await asleep(2)

            await _load_channels_from_db()
            await asleep(2)

            await setup_bot_commands(StreamBot)
            await asleep(2)

            if Telegram.TORRENT_DOWNLOADS_ENABLED:
                await TORRENT_DOWNLOAD_MANAGER.start()

            await restart_notification()

            if Telegram.SUBSCRIPTION:
                loop.create_task(subscription_checker_loop(StreamBot))
                LOGGER.info("Subscription Checker Task Started.")

            LOGGER.info("Telegram clients started successfully.")
            gc.collect()
            gc.freeze()
            if startup_failures:
                minutes = int((loop.time() - (first_attempt_at or loop.time())) / 60)
                schedule_owner_alert(
                    f"⚠️ Telegram clients RECOVERED after {startup_failures} failed "
                    f"attempt(s) over ~{minutes} min. All bots online.",
                    key="bot-startup-recovered",
                    cooldown_sec=60,
                )
            schedule_owner_alert(
                f"Telegram-Stremio v{__version__} started successfully.",
                key="app-started",
                cooldown_sec=300,
            )
            return
        except Exception as startup_exc:
            LOGGER.error("Telegram client startup failed; retrying in 60 seconds:\n" + format_exc())
            startup_failures += 1
            if first_attempt_at is None:
                first_attempt_at = loop.time()
            # Delivered only when some client is still connected (partial
            # failures); the recovery alert above covers the fully-down case.
            schedule_owner_alert(
                f"⚠️ Telegram client startup failed (attempt {startup_failures}), "
                f"retrying in 60s: {type(startup_exc).__name__}",
                key="bot-startup-failed",
                cooldown_sec=900,
            )
            for client in (StreamBot, Helper, Userbot):
                try:
                    if client is not None and getattr(client, "is_connected", False):
                        await client.stop()
                except Exception:
                    LOGGER.warning("Ignoring Telegram client cleanup error during retry.", exc_info=True)
            await asleep(60)


async def start_services():
    try:
        LOGGER.info(f"Initializing Telegram-Stremio v-{__version__}")
        await asleep(1.2)
        
        await db.connect()
        await asleep(1.2)

        await SettingsManager.initialize(db)
        await asleep(0.3)

        await scan_manager.load(db)
        await asleep(0.2)

        duplicate_manager.bind_db(db)

        LOGGER.info("Initializing Telegram-Stremio Web Server...")
        loop.create_task(server.serve())
        loop.create_task(ping())

        try:
            from Backend.helper.production_ops import ops_watch_loop

            loop.create_task(ops_watch_loop())
        except Exception:
            LOGGER.warning("Ops watch loop could not be started.", exc_info=True)

        try:
            from Backend.helper.production_ops import wrapped_rollup_loop

            loop.create_task(wrapped_rollup_loop(db))
        except Exception:
            LOGGER.warning("Wrapped rollup loop could not be started.", exc_info=True)

        try:
            from Backend.helper.identity_repair import start_identity_repair_service

            # Heal imdb-less docs (Machante class) shortly after boot, then daily.
            start_identity_repair_service()
        except Exception:
            LOGGER.warning("Identity repair service could not be started.", exc_info=True)

        try:
            from Backend.helper.production_ops import insights_digest_loop

            # Daily owner-only viewer-insights digest (~08:30 IST).
            loop.create_task(insights_digest_loop(db))
        except Exception:
            LOGGER.warning("Insights digest loop could not be started.", exc_info=True)

        link_checker_task = DeadLinkChecker(db, app, check_interval_hours=24)
        loop.create_task(link_checker_task.start())

        if Telegram.BACKUP_ENABLED:
            loop.create_task(start_backup_loop(db))
            LOGGER.info("Production backup loop started.")

        if AUTO_CATALOG_ON_STARTUP:
            loop.create_task(start_auto_catalog_sync_background(
                db,
                delay_seconds=AUTO_SYNC_DELAY_SECONDS,
                full_rebuild=AUTO_CATALOG_FULL_REBUILD_ON_STARTUP,
            ))

        loop.create_task(start_auto_catalog_interval_loop(db))

        if Telegram.IPTV_ENABLED and Telegram.IPTV_AUTO_SYNC:
            loop.create_task(start_iptv_sync_background(
                db,
                force=False,
                delay_seconds=Telegram.IPTV_SYNC_START_DELAY_SECONDS,
            ))
            loop.create_task(start_iptv_interval_loop(db))

        loop.create_task(start_telegram_services())
        
        LOGGER.info("Telegram-Stremio Started Successfully!")
        await idle()
    except Exception:
        LOGGER.error("Error during startup:\n" + format_exc())

async def stop_services():
    try:
        LOGGER.info("Stopping services...")

        pending_tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        for task in pending_tasks:
            task.cancel()
        
        await asyncio.gather(*pending_tasks, return_exceptions=True)

        await StreamBot.stop()
        await Helper.stop()
        if Userbot is not None:
            await Userbot.stop()

        await db.disconnect()
        
        LOGGER.info("Services stopped successfully.")
    except Exception:
        LOGGER.error("Error during shutdown:\n" + format_exc())

if __name__ == '__main__':
    try:
        loop.run_until_complete(start_services())
    except KeyboardInterrupt:
        LOGGER.info('Service Stopping...')
    except Exception:
        LOGGER.error(format_exc())
    finally:
        loop.run_until_complete(stop_services())
        loop.stop()
        logging.shutdown()  
