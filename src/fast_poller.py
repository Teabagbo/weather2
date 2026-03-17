"""
Fast temperature poller — 3 sources polled every 60 seconds.

  1. METAR via aviationweather.gov (airport obs every 20-30 min)
  2. Open-Meteo current weather (~15 min latency)
  3. NOAA raw METAR text files (~30 min)

All polled in parallel. First NEW reading triggers Telegram alert.
"""
import asyncio
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional

import aiohttp

from config import CITIES, FAST_POLL_INTERVAL

logger = logging.getLogger("fast_temp")

ICAO_MAP = {
    "london":  ["EGLC"],
    "toronto": ["CYYZ"],
}
ICAO_TO_CITY = {}
for city, codes in ICAO_MAP.items():
    for code in codes:
        ICAO_TO_CITY[code] = city
ALL_ICAO = [c for codes in ICAO_MAP.values() for c in codes]


@dataclass
class FastReading:
    city: str
    temp_c: float
    source: str
    obs_time: datetime
    station: str
    raw: str = ""


class FastTemperaturePoller:
    def __init__(self, on_new_reading: Callable[[FastReading], None]):
        self._on_new = on_new_reading
        self._session: Optional[aiohttp.ClientSession] = None
        self._last_obs_time: Dict[str, datetime] = {}
        self._last_temp: Dict[str, float] = {}
        self._running = False

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=12),
                connector=aiohttp.TCPConnector(limit=20, keepalive_timeout=60),
                headers={"User-Agent": "WeatherBot/1.0"},
            )
        return self._session

    async def _poll_awc_metar(self) -> List[FastReading]:
        session = await self._get_session()
        ids = ",".join(ALL_ICAO)
        url = f"https://aviationweather.gov/api/data/metar?ids={ids}&format=json"
        readings = []
        try:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return []
                data = await resp.json()
            for obs in data:
                icao = obs.get("icaoId", "")
                city = ICAO_TO_CITY.get(icao)
                if not city or obs.get("temp") is None:
                    continue
                obs_ts = obs.get("obsTime")
                obs_time = datetime.fromtimestamp(obs_ts, tz=timezone.utc) if obs_ts else datetime.now(timezone.utc)
                readings.append(FastReading(
                    city=city, temp_c=round(float(obs["temp"]), 1),
                    source="METAR", obs_time=obs_time,
                    station=icao, raw=obs.get("rawOb", ""),
                ))
        except Exception as e:
            logger.debug("AWC error: %s", e)
        return readings

    async def _poll_openmeteo_current(self) -> List[FastReading]:
        session = await self._get_session()
        readings = []
        lats = ",".join(str(CITIES[c].lat) for c in CITIES)
        lons = ",".join(str(CITIES[c].lon) for c in CITIES)
        url = f"https://api.open-meteo.com/v1/forecast?latitude={lats}&longitude={lons}&current=temperature_2m&timezone=UTC"
        try:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return []
                data = await resp.json()
            results = data if isinstance(data, list) else [data]
            city_keys = list(CITIES.keys())
            for i, result in enumerate(results):
                if i >= len(city_keys):
                    break
                city = city_keys[i]
                current = result.get("current", {})
                temp = current.get("temperature_2m")
                if temp is None:
                    continue
                time_str = current.get("time", "")
                try:
                    obs_time = datetime.fromisoformat(time_str.replace("Z", "+00:00"))
                    if obs_time.tzinfo is None:
                        obs_time = obs_time.replace(tzinfo=timezone.utc)
                except (ValueError, AttributeError):
                    obs_time = datetime.now(timezone.utc)
                readings.append(FastReading(
                    city=city, temp_c=round(float(temp), 1),
                    source="OpenMeteo", obs_time=obs_time,
                    station=f"{CITIES[city].lat},{CITIES[city].lon}",
                ))
        except Exception as e:
            logger.debug("OpenMeteo current error: %s", e)
        return readings

    async def _poll_noaa_raw(self) -> List[FastReading]:
        session = await self._get_session()
        readings = []
        for icao in ALL_ICAO:
            city = ICAO_TO_CITY.get(icao)
            if not city:
                continue
            url = f"https://tgftp.nws.noaa.gov/data/observations/metar/stations/{icao}.TXT"
            try:
                async with session.get(url) as resp:
                    if resp.status != 200:
                        continue
                    text = await resp.text()
                lines = text.strip().split("\n")
                if len(lines) < 2:
                    continue
                try:
                    obs_time = datetime.strptime(lines[0].strip(), "%Y/%m/%d %H:%M").replace(tzinfo=timezone.utc)
                except ValueError:
                    obs_time = datetime.now(timezone.utc)
                temp_match = re.search(r'\b(M?\d{1,2})/(M?\d{1,2})\b', lines[1])
                if not temp_match:
                    continue
                temp_c = float(temp_match.group(1).replace("M", "-"))
                readings.append(FastReading(
                    city=city, temp_c=temp_c, source="NOAA-raw",
                    obs_time=obs_time, station=icao, raw=lines[1].strip(),
                ))
            except Exception:
                continue
        return readings

    async def _poll_all(self):
        results = await asyncio.gather(
            self._poll_awc_metar(),
            self._poll_openmeteo_current(),
            self._poll_noaa_raw(),
            return_exceptions=True,
        )
        all_readings = []
        for r in results:
            if isinstance(r, list):
                all_readings.extend(r)

        # Ensure all datetimes are tz-aware before comparing
        for reading in all_readings:
            if reading.obs_time.tzinfo is None:
                reading.obs_time = reading.obs_time.replace(tzinfo=timezone.utc)

        best: Dict[str, FastReading] = {}
        for reading in all_readings:
            existing = best.get(reading.city)
            if existing is None or reading.obs_time > existing.obs_time:
                best[reading.city] = reading

        for city, reading in best.items():
            last_time = self._last_obs_time.get(city)
            last_temp = self._last_temp.get(city)
            if (last_time is None or reading.obs_time > last_time or
                    last_temp is None or reading.temp_c != last_temp):
                self._last_obs_time[city] = reading.obs_time
                self._last_temp[city] = reading.temp_c
                logger.info("New: %s %s %.1f°C via %s", city, reading.obs_time.strftime("%H:%M"), reading.temp_c, reading.source)
                self._on_new(reading)

    async def run(self):
        self._running = True
        logger.info("Fast poller started (%ds, 3 sources)", FAST_POLL_INTERVAL)
        while self._running:
            try:
                await self._poll_all()
            except Exception as e:
                logger.error("Poll error: %s", e)
            await asyncio.sleep(FAST_POLL_INTERVAL)

    async def stop(self):
        self._running = False
        if self._session:
            await self._session.close()
