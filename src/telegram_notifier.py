"""
Telegram notifications.

Message types:
  🔴 LIVE temp   — compact one-liner, only on change
  🔵 FORECAST    — batched consensus, sent when any model updates
  ⚙️ SYSTEM      — startup, errors
"""
import logging
from datetime import datetime, timezone
from typing import Dict, Optional

import aiohttp

from config import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID

logger = logging.getLogger("telegram")
TELEGRAM_API = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"


class TelegramNotifier:
    def __init__(self):
        self._session: Optional[aiohttp.ClientSession] = None
        self._enabled = bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)
        if not self._enabled:
            logger.warning("Telegram not configured")

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            )
        return self._session

    async def send(self, text: str, parse_mode: str = "HTML",
                   silent: bool = False):
        if not self._enabled:
            logger.debug("TG: %s", text[:80])
            return
        session = await self._get_session()
        try:
            payload = {
                "chat_id": TELEGRAM_CHAT_ID,
                "text": text,
                "parse_mode": parse_mode,
                "disable_web_page_preview": True,
                "disable_notification": silent,
            }
            async with session.post(f"{TELEGRAM_API}/sendMessage", json=payload) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    logger.error("TG %s: %s", resp.status, body[:200])
        except Exception as e:
            logger.error("TG error: %s", e)

    # ── 🔴 LIVE TEMPERATURE ──────────────────────────────────────────

    async def send_fast_reading(self, reading):
        text = (
            f"🔴 <b>{reading.city.upper()}</b>  "
            f"<b>{reading.temp_c}°C</b>  "
            f"<i>{reading.obs_time.strftime('%H:%M')}</i>  "
            f"<code>{reading.source}</code>"
        )
        await self.send(text)

    async def send_observation(self, reading):
        text = (
            f"🔴 <b>{reading.city.upper()}</b>  "
            f"<b>{reading.temp_c}°C</b>  "
            f"<i>{reading.obs_time.strftime('%H:%M')}</i>  "
            f"<code>WIS2</code>"
        )
        await self.send(text)

    # ── 🔵 FORECAST CONSENSUS ────────────────────────────────────────

    async def send_forecast_update(self, consensus_by_city: Dict, target_date: str):
        """
        Sent whenever ANY model updates. One message, all cities.

        Example:
        🔵 Forecast 2026-03-18 (model update)

        LONDON   12°C +0.7 ⬆
          ECMWF 12.8  GFS 12.3  ICON 12.1

        PARIS    13°C  →  ●
          ECMWF 13.0  GFS 13.1  ICON 12.9
        """
        if not consensus_by_city:
            return

        now = datetime.now(timezone.utc).strftime("%H:%M")
        header = f"🔵 <b>Forecast {target_date}</b>  <i>{now}</i>\n"
        lines = []

        for city_key in ["london", "toronto"]:
            c = consensus_by_city.get(city_key)
            if not c:
                continue

            models_str = "  ".join(
                f"{m.upper()} {v:.1f}" for m, v in sorted(c.model_means.items())
            )

            conf = ""
            if c.confidence == "low":
                conf = " ⚠️"

            lines.append(
                f"<b>{city_key.upper()}</b>  "
                f"<b>{c.consensus_deg}°C {c.bias_str}</b> {c.arrow}{conf}\n"
                f"<code>  {models_str}  ({c.ensemble_total})</code>"
            )

        text = header + "\n".join(lines)
        await self.send(text, silent=True)

    # ── ⚙️ SYSTEM ────────────────────────────────────────────────────

    async def send_startup(self):
        from config import CITIES, MODEL_POLL_INTERVAL, FAST_POLL_INTERVAL
        cities = ", ".join(c.name for c in CITIES.values())
        text = (
            f"⚙️ <b>Bot started</b>\n"
            f"{cities}\n"
            f"Live: {FAST_POLL_INTERVAL}s | Models: {MODEL_POLL_INTERVAL}s "
            f"(GFS+ECMWF+ICON)\n"
            f"{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}"
        )
        await self.send(text)

    async def send_error(self, msg: str):
        await self.send(f"⚠️ {msg[:500]}")

    async def close(self):
        if self._session:
            await self._session.close()
