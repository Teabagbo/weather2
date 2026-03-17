"""
WIS2 Global Broker MQTT listener.
Subscribes to SYNOP via Météo-France, filters target stations, decodes BUFR.
"""
import asyncio
import json
import logging
import ssl
import time
from datetime import datetime, timezone
from typing import Callable, Dict, Optional, Set

import aiohttp
import paho.mqtt.client as mqtt

from config import (CITIES, WIS2_BROKER_HOST, WIS2_BROKER_PASS,
                    WIS2_BROKER_PORT, WIS2_BROKER_USER, WIS2_TOPIC_SYNOP)

logger = logging.getLogger("wis2")


class TemperatureReading:
    __slots__ = ("station_id", "city", "temp_c", "obs_time", "recv_time")
    def __init__(self, station_id, city, temp_c, obs_time, recv_time):
        self.station_id = station_id
        self.city = city
        self.temp_c = temp_c
        self.obs_time = obs_time
        self.recv_time = recv_time


class WIS2Listener:
    def __init__(self, on_reading: Callable):
        self._on_reading = on_reading
        self._loop = None
        self._session = None
        self._station_to_city = {}
        self._target_stations = set()
        for ck, cfg in CITIES.items():
            for sid in cfg.wmo_station_ids:
                self._station_to_city[sid] = ck
                self._target_stations.add(sid)

        self._client = mqtt.Client(client_id=f"wxbot-{int(time.time())}",
                                   protocol=mqtt.MQTTv311, transport="tcp")
        self._client.username_pw_set(WIS2_BROKER_USER, WIS2_BROKER_PASS)
        self._client.tls_set_context(ssl.create_default_context())
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message
        self._client.on_disconnect = self._on_disconnect

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to WIS2 Global Broker %s:%s", WIS2_BROKER_HOST, WIS2_BROKER_PORT)
            client.subscribe(WIS2_TOPIC_SYNOP, qos=1)
            logger.info("Subscribed: %s", WIS2_TOPIC_SYNOP)
        else:
            logger.error("WIS2 connect failed rc=%s", rc)

    def _on_disconnect(self, client, userdata, rc):
        logger.warning("WIS2 disconnected rc=%s", rc)

    def _on_message(self, client, userdata, msg):
        recv = time.monotonic()
        try:
            payload = json.loads(msg.payload)
        except Exception:
            return
        props = payload.get("properties", {})
        wsi = props.get("wigos_station_identifier", "")
        if wsi not in self._target_stations:
            data_id = props.get("data_id", "")
            matched = False
            for sid in self._target_stations:
                if sid.split("-")[-1] in data_id:
                    wsi = sid; matched = True; break
            if not matched:
                return

        city = self._station_to_city.get(wsi, "unknown")
        download_url = None
        for link in payload.get("links", []):
            if link.get("rel") == "canonical":
                download_url = link.get("href"); break

        pt = props.get("pubtime", props.get("datetime", ""))
        if download_url and self._loop:
            asyncio.run_coroutine_threadsafe(
                self._fetch(download_url, wsi, city, pt, recv), self._loop)

    async def _fetch(self, url, station_id, city, pub_time, recv):
        if not self._session:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        try:
            async with self._session.get(url) as resp:
                if resp.status != 200:
                    return
                data = await resp.read()
                temp = self._decode(data)
                if temp is not None:
                    try:
                        ot = datetime.fromisoformat(pub_time.replace("Z", "+00:00"))
                    except (ValueError, AttributeError):
                        ot = datetime.now(timezone.utc)
                    self._on_reading(TemperatureReading(station_id, city, temp, ot, recv))
        except Exception as e:
            logger.error("WIS2 fetch error: %s", e)

    def _decode(self, data):
        try:
            import eccodes
            mid = eccodes.codes_bufr_new_from_message(data)
            eccodes.codes_set(mid, "unpack", 1)
            for key in ["airTemperature", "airTemperatureAt2M",
                        "maximumTemperatureAtHeightAndOverPeriodSpecified"]:
                try:
                    val = eccodes.codes_get(mid, key)
                    if val != eccodes.CODES_MISSING_DOUBLE:
                        t = val - 273.15 if val > 100 else val
                        eccodes.codes_release(mid)
                        return round(t, 1)
                except eccodes.KeyValueNotFoundError:
                    continue
            eccodes.codes_release(mid)
        except ImportError:
            pass
        except Exception as e:
            logger.error("BUFR error: %s", e)
        return None

    def start(self, loop):
        self._loop = loop
        self._client.connect_async(WIS2_BROKER_HOST, WIS2_BROKER_PORT)
        self._client.loop_start()
        logger.info("WIS2 listener started")

    async def stop(self):
        self._client.loop_stop()
        self._client.disconnect()
        if self._session:
            await self._session.close()
