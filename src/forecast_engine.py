"""
Multi-model ensemble forecast engine.

Polls GFS / ECMWF / ICON ensembles independently every 5 minutes.
When ANY model returns new data (different mean than last seen),
rebuilds consensus and fires callback → Telegram update.

Models:
  GFS      31 members  — US NOAA, runs 00/06/12/18 UTC
  ECMWF    51 members  — European, runs 00/12 UTC, most accurate
  ICON     40 members  — German DWD, runs 00/06/12/18 UTC
"""
import asyncio
import logging
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import Callable, Dict, List, Optional, Tuple

import aiohttp
import numpy as np

from config import CITIES, CityConfig, MODEL_POLL_INTERVAL, OPENMETEO_ENSEMBLE_URL

logger = logging.getLogger("forecast")

MODELS = {
    "gfs":   "gfs_seamless",
    "ecmwf": "ecmwf_ifs025",
    "icon":  "icon_seamless",
}


@dataclass
class ModelSnapshot:
    model: str
    city: str
    target_date: str
    values: List[float]
    mean: float
    std: float
    fetch_time: float


@dataclass
class Consensus:
    city: str
    target_date: str
    consensus_deg: int
    bias: float
    confidence: str
    model_means: Dict[str, float]
    ensemble_total: int

    @property
    def bias_str(self) -> str:
        if abs(self.bias) < 0.3:
            return "→"
        return f"{'+' if self.bias > 0 else ''}{self.bias:.1f}"

    @property
    def arrow(self) -> str:
        if abs(self.bias) < 0.3:
            return "●"
        return "⬆" if self.bias > 0 else "⬇"


class ForecastEngine:
    def __init__(self, on_update: Callable[[Dict[str, Consensus], str], None]):
        """
        on_update(consensus_by_city, target_date) is called whenever
        any model returns new data and consensus changes.
        """
        self._on_update = on_update
        self._session: Optional[aiohttp.ClientSession] = None
        self._running = False

        # State: city:date:model → last mean seen
        self._last_means: Dict[str, float] = {}
        # State: city:date:model → latest snapshot
        self._snapshots: Dict[str, ModelSnapshot] = {}

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=15),
                connector=aiohttp.TCPConnector(limit=20, keepalive_timeout=60),
            )
        return self._session

    # ── Poll loop ─────────────────────────────────────────────────────

    async def run(self):
        self._running = True
        logger.info("Forecast engine started (poll=%ds, models=%s)",
                    MODEL_POLL_INTERVAL, ",".join(MODELS.keys()))

        # Initial fetch — all models, all cities
        await self._poll_all()

        while self._running:
            await asyncio.sleep(MODEL_POLL_INTERVAL)
            await self._poll_all()

    async def _poll_all(self):
        """Poll every model × city × date. Detect changes, rebuild consensus."""
        now = datetime.now(timezone.utc)
        today = now.strftime("%Y-%m-%d")
        tomorrow = (now + timedelta(days=1)).strftime("%Y-%m-%d")

        for target_date in [today, tomorrow]:
            changed = False

            for city_key, cfg in CITIES.items():
                for model_name, model_id in MODELS.items():
                    try:
                        snap = await self._fetch_model(
                            cfg, city_key, target_date, model_name, model_id
                        )
                        if not snap:
                            continue

                        key = f"{city_key}:{target_date}:{model_name}"
                        old_mean = self._last_means.get(key)

                        # Detect change: mean shifted by >= 0.1°C
                        if old_mean is None or abs(snap.mean - old_mean) >= 0.1:
                            if old_mean is not None:
                                logger.info(
                                    "Model update: %s %s %s %.1f→%.1f°C",
                                    model_name, city_key, target_date,
                                    old_mean, snap.mean
                                )
                            self._last_means[key] = snap.mean
                            self._snapshots[key] = snap
                            changed = True
                        else:
                            self._snapshots[key] = snap

                    except Exception as e:
                        logger.debug("Fetch %s/%s/%s error: %s",
                                     model_name, city_key, target_date, e)

            # If anything changed for this date, rebuild consensus and notify
            if changed:
                consensus = self._build_all_consensus(target_date)
                if consensus:
                    self._on_update(consensus, target_date)

    # ── Single model fetch ────────────────────────────────────────────

    async def _fetch_model(self, cfg: CityConfig, city_key: str,
                            target_date: str, model_name: str,
                            model_id: str) -> Optional[ModelSnapshot]:
        session = await self._get_session()
        params = {
            "latitude": cfg.lat, "longitude": cfg.lon,
            "daily": "temperature_2m_max",
            "models": model_id,
            "start_date": target_date, "end_date": target_date,
            "temperature_unit": "celsius", "timezone": "UTC",
        }
        try:
            async with session.get(OPENMETEO_ENSEMBLE_URL, params=params) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()

            raw = data.get("daily", {}).get("temperature_2m_max", [])
            if not raw:
                return None

            if isinstance(raw[0], list):
                values = [m[0] for m in raw if isinstance(m, list) and m[0] is not None]
            else:
                values = [v for v in raw if v is not None]

            if len(values) < 2:
                return None

            arr = np.array(values, dtype=float)
            return ModelSnapshot(
                model=model_name, city=city_key, target_date=target_date,
                values=values,
                mean=float(np.mean(arr)), std=float(np.std(arr)),
                fetch_time=time.monotonic(),
            )
        except Exception:
            return None

    # ── Consensus ─────────────────────────────────────────────────────

    def _build_all_consensus(self, target_date: str) -> Dict[str, Consensus]:
        results = {}
        for city_key in CITIES:
            c = self._build_city_consensus(city_key, target_date)
            if c:
                results[city_key] = c
        return results

    def _build_city_consensus(self, city_key: str,
                               target_date: str) -> Optional[Consensus]:
        model_snaps: Dict[str, ModelSnapshot] = {}
        for model_name in MODELS:
            key = f"{city_key}:{target_date}:{model_name}"
            snap = self._snapshots.get(key)
            if snap:
                model_snaps[model_name] = snap

        if not model_snaps:
            return None

        all_values = []
        model_means = {}
        for name, snap in model_snaps.items():
            all_values.extend(snap.values)
            model_means[name] = snap.mean

        rounded = [round(v) for v in all_values]
        consensus_deg = Counter(rounded).most_common(1)[0][0]

        overall_mean = float(np.mean(all_values))
        bias = round(overall_mean - consensus_deg, 1)

        means_list = list(model_means.values())
        spread = max(means_list) - min(means_list) if len(means_list) >= 2 else 0
        if spread < 1.0:
            confidence = "high"
        elif spread < 2.5:
            confidence = "medium"
        else:
            confidence = "low"

        return Consensus(
            city=city_key, target_date=target_date,
            consensus_deg=consensus_deg, bias=bias,
            confidence=confidence, model_means=model_means,
            ensemble_total=len(all_values),
        )

    # keep old interface for summary
    async def get_all_consensus(self, target_date=None):
        if target_date is None:
            target_date = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")
        return self._build_all_consensus(target_date)

    async def get_all_forecasts(self, target_date=None):
        return await self.get_all_consensus(target_date)

    async def stop(self):
        self._running = False
        if self._session:
            await self._session.close()
        logger.info("Forecast engine stopped")
