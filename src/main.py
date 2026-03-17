"""
Main bot — Temperature alert pipeline.

  1. Fast poller (60s): METAR + Open-Meteo current + NOAA raw → 🔴 Telegram
  2. WIS2 MQTT (push): SYNOP observations → 🔴 Telegram
  3. Forecast engine (5 min): GFS + ECMWF + ICON polled independently
     → on ANY model change → rebuild consensus → 🔵 Telegram
"""
import asyncio
import logging
import signal
from typing import Dict

from config import CITIES, LOG_LEVEL
from fast_poller import FastTemperaturePoller, FastReading
from forecast_engine import ForecastEngine, Consensus
from telegram_notifier import TelegramNotifier
from wis2_listener import WIS2Listener, TemperatureReading

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("bot")


class WeatherBot:
    def __init__(self):
        self.telegram = TelegramNotifier()
        self.forecast = ForecastEngine(on_update=self._on_forecast_update)
        self.wis2 = WIS2Listener(on_reading=self._on_wis2_reading)
        self.fast_poller = FastTemperaturePoller(on_new_reading=self._on_fast_reading)
        self._latest_obs: dict[str, float] = {}
        self._loop: asyncio.AbstractEventLoop = None
        self._running = False

    # ── Callbacks ─────────────────────────────────────────────────────

    def _on_wis2_reading(self, reading: TemperatureReading):
        self._latest_obs[reading.city] = reading.temp_c
        if self._loop and self._loop.is_running():
            asyncio.run_coroutine_threadsafe(
                self.telegram.send_observation(reading), self._loop)

    def _on_fast_reading(self, reading: FastReading):
        self._latest_obs[reading.city] = reading.temp_c
        if self._loop and self._loop.is_running():
            asyncio.run_coroutine_threadsafe(
                self.telegram.send_fast_reading(reading), self._loop)

    def _on_forecast_update(self, consensus: Dict[str, Consensus], target_date: str):
        """Called by forecast engine when any model returns new data."""
        logger.info("Forecast update for %s — sending to Telegram", target_date)
        if self._loop and self._loop.is_running():
            asyncio.run_coroutine_threadsafe(
                self.telegram.send_forecast_update(consensus, target_date),
                self._loop)

    # ── Main ──────────────────────────────────────────────────────────

    async def run(self):
        self._loop = asyncio.get_event_loop()
        self._running = True

        logger.info("=" * 50)
        logger.info("Weather Temperature Bot starting")
        logger.info("Cities: %s", ", ".join(c.name for c in CITIES.values()))
        logger.info("=" * 50)

        await self.telegram.send_startup()

        self.wis2.start(self._loop)

        poller_task = asyncio.create_task(self.fast_poller.run())
        forecast_task = asyncio.create_task(self.forecast.run())

        # Keep alive
        while self._running:
            await asyncio.sleep(60)

    async def shutdown(self):
        logger.info("Shutting down...")
        self._running = False
        await self.fast_poller.stop()
        await self.forecast.stop()
        await self.wis2.stop()
        await self.telegram.send("🛑 Bot stopped")
        await self.telegram.close()


async def main():
    bot = WeatherBot()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(bot.shutdown()))
    try:
        await bot.run()
    except KeyboardInterrupt:
        await bot.shutdown()

if __name__ == "__main__":
    asyncio.run(main())
