"""Entry point:  python -m app.bot"""
from __future__ import annotations

import asyncio
import logging
import signal
import sys

from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import Message
from sqlalchemy import func, select

from config import Settings
from database import db, db_retry
from leaderboard import LeaderboardManager, fetch_top
from models import TrackedToken
from dexscreener import DexScreenerSource
from utils import fmt_gain, setup_logging
from workers import BEATS, Context, run_workers, start_health_server

log = logging.getLogger("bot")


async def counts() -> tuple[int, int]:
    async with db.session() as s:
        total = (await s.execute(select(func.count()).select_from(TrackedToken))).scalar_one()
        qualified = (await s.execute(select(func.count()).select_from(TrackedToken)
                                     .where(TrackedToken.crossed_50_at.is_not(None)))).scalar_one()
    return total, qualified


async def init_database_forever(cfg: Settings) -> None:
    """Keep trying until PostgreSQL is reachable (Railway may start the app before the DB)."""
    delay = 2.0
    while True:
        try:
            db.init(cfg.database_url, ssl=cfg.db_ssl, pool_size=cfg.db_pool_size)
            await db.init_schema()
            total, qualified = await db_retry(counts, "startup counts")
            log.info("[DATABASE] Connected. Loaded %d tracked tokens (%d crossed +%g%%)", total, qualified, cfg.qualify_gain_percent)
            return
        except Exception as e:
            log.error("[ERROR] Database not ready (%s: %s) - retrying in %.0fs", e.__class__.__name__, e, delay)
            await db.dispose()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


def build_dispatcher(cfg: Settings, manager: LeaderboardManager) -> Dispatcher:
    router = Router()
    router.message.filter(F.from_user.id.in_(set(cfg.admin_ids)))

    @router.message(Command("status"))
    async def status(m: Message) -> None:
        total, qualified = await db_retry(counts, "counts")
        lines = [f"Tracked: {total} | Crossed +{cfg.qualify_gain_percent:g}%: {qualified}"]
        for n, b in BEATS.items():
            lines.append(f"{n}: failures={b.failures}")
        await m.answer("\n".join(lines))

    @router.message(Command("top"))
    async def top(m: Message) -> None:
        rows = await fetch_top(10)
        await m.answer("\n".join(f"{i}. ${t.symbol} {fmt_gain(t.peak_gain_percent)}" for i, t in enumerate(rows, 1)) or "Empty")

    @router.message(Command("refresh"))
    async def refresh(m: Message) -> None:
        await manager.update()
        await m.answer("Leaderboard refreshed")

    dp = Dispatcher()
    dp.include_router(router)
    return dp


async def poll_forever(dp: Dispatcher, bot: Bot) -> None:
    while True:
        try:
            await dp.start_polling(bot, handle_signals=False, close_bot_session=False)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("[ERROR] polling stopped (%s) - restarting in 10s", e)
        await asyncio.sleep(10)


async def main() -> int:
    setup_logging()
    cfg = Settings.load()
    errors = cfg.validate()
    if errors:
        for e in errors:
            log.error("[ERROR] Config: %s", e)
        return 1
    if not cfg.trending_button_url:
        log.warning("TRENDING_BUTTON_URL not set: leaderboard will have no button")

    health = await start_health_server(cfg.port)   # up first so Railway sees the service alive
    await init_database_forever(cfg)

    bot = Bot(cfg.bot_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    source = DexScreenerSource(cfg)
    manager = LeaderboardManager(bot, cfg)
    ctx = Context(cfg, source, bot, manager)

    tasks = [asyncio.create_task(run_workers(ctx), name="workers")]
    if cfg.admin_ids:
        tasks.append(asyncio.create_task(poll_forever(build_dispatcher(cfg, manager), bot), name="polling"))

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass
    await stop.wait()
    log.info("Shutting down...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await source.close()
    await bot.session.close()
    await db.dispose()
    await health.cleanup()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
