import os
import re
import json
import time
import base64
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from pydantic import BaseModel
from google import genai
import httpx
import urllib.parse
import logging
import asyncio
import websockets
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

# ============================================================
# 🎙️ FRIDAY / ALEXA — GEMINI 3.8 LIVE RAW WEBSOCKET BRIDGE
# ESP32 <-> Render <-> Gemini Live
# ============================================================

GEMINI_LIVE_MODEL = os.getenv("GEMINI_LIVE_MODEL", "gemini-3.8-live")
GEMINI_LIVE_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_LIVE_WS_HOST = "generativelanguage.googleapis.com"
GEMINI_LIVE_WS_PATH = "/ws/google.ai.generativelanguage.v1alpha.GenerativeService.BidiGenerateContent"

# 100 ms of 16 kHz 16-bit mono silence (3200 zero bytes) for idle-only keepalive
_SILENT_PCM_100MS_JSON = json.dumps(
    {
        "realtimeInput": {
            "audio": {
                "data": base64.b64encode(bytes(3200)).decode("ascii"),
                "mimeType": "audio/pcm;rate=16000",
            }
        }
    },
    separators=(",", ":"),
)
KEEPALIVE_IDLE_SECONDS = 90.0


def _find_audio_payloads(node):
    """Find Gemini Live inline audio payloads anywhere in the response JSON."""
    found = []
    if isinstance(node, dict):
        for key in ("inlineData", "inline_data", "audio"):
            obj = node.get(key)
            if isinstance(obj, dict):
                data = obj.get("data")
                mime = obj.get("mimeType") or obj.get("mime_type") or ""
                if isinstance(data, str) and len(data) >= 8 and (not mime or str(mime).lower().startswith("audio/")):
                    found.append((data, str(mime or "audio/pcm")))
        for value in node.values():
            found.extend(_find_audio_payloads(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(_find_audio_payloads(value))
    return found


def _build_lightweight_control_json(payload: dict) -> str | None:
    """Only forward meaningful control/transcript JSON to ESP32.
    Drops empty {} keepalives and stripped 119-byte inlineData skeletons!
    """
    if not isinstance(payload, dict) or not payload:
        return None

    out = {}
    for top_key in ("setupComplete", "sessionResumptionUpdate", "goAway", "toolCall", "error"):
        if top_key in payload:
            out[top_key] = payload[top_key]

    sc = payload.get("serverContent")
    if isinstance(sc, dict):
        sc_out = {}
        for k in ("turnComplete", "interrupted", "inputTranscription", "outputTranscription", "interimInputTranscription"):
            if k in sc and sc[k]:
                sc_out[k] = sc[k]
        if sc_out:
            out["serverContent"] = sc_out

    if not out:
        return None
    return json.dumps(out, separators=(",", ":"), ensure_ascii=False)


# Keep only one active ESP32 -> Gemini bridge in this Render worker.
_active_bridge_task = None
_active_bridge_websocket = None
_invalid_resume_handles: set[str] = set()


@app.websocket("/ws/gemini-bridge")
async def gemini_live_bridge(websocket: WebSocket):
    global _active_bridge_task, _active_bridge_websocket

    await websocket.accept()
    current_task = asyncio.current_task()

    # Replace an older bridge before opening another Gemini Live socket.
    previous_task = _active_bridge_task
    previous_websocket = _active_bridge_websocket
    _active_bridge_task = current_task
    _active_bridge_websocket = websocket

    if previous_task and previous_task is not current_task and not previous_task.done():
        logger.warning("[GEMINI BRIDGE] Replacing stale ESP32 bridge before reconnect")
        try:
            if previous_websocket is not None:
                await previous_websocket.close(code=1012, reason="Replaced by reconnecting ESP32")
        except Exception:
            pass
        previous_task.cancel()
        await asyncio.gather(previous_task, return_exceptions=True)
        await asyncio.sleep(0.35)

    if not GEMINI_LIVE_API_KEY:
        logger.error("[GEMINI BRIDGE] GEMINI_API_KEY is missing on Render")
        try:
            await websocket.close(code=1011, reason="Gemini API key not configured")
        except Exception:
            pass
        if _active_bridge_task is current_task:
            _active_bridge_task = None
            _active_bridge_websocket = None
        return

    gemini_uri = (
        f"wss://{GEMINI_LIVE_WS_HOST}{GEMINI_LIVE_WS_PATH}"
        f"?key={urllib.parse.quote(GEMINI_LIVE_API_KEY, safe='')}"
    )
    current_resume_handle = ""
    bridge_failed = False
    setup_done = False
    gemini_busy = False
    last_activity = time.monotonic()

    logger.info("[GEMINI BRIDGE] ESP32 connected; opening Gemini Live socket")

    try:
        async with websockets.connect(
            gemini_uri,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=3,
            max_size=None,
            compression=None,
            open_timeout=15,
        ) as gemini_ws:
            logger.info("[GEMINI BRIDGE] Gemini Live connected")

            async def esp_to_gemini():
                nonlocal current_resume_handle, last_activity
                while True:
                    message = await websocket.receive()
                    msg_type = message.get("type")
                    if msg_type == "websocket.disconnect":
                        raise WebSocketDisconnect()

                    if message.get("text") is not None:
                        outgoing = message["text"]
                        try:
                            parsed = json.loads(outgoing)
                            setup = parsed.get("setup") if isinstance(parsed, dict) else None
                            if isinstance(setup, dict):
                                resumption = setup.get("sessionResumption")
                                if isinstance(resumption, dict):
                                    handle = resumption.get("handle")
                                    if isinstance(handle, str) and handle:
                                        current_resume_handle = handle
                                        if handle in _invalid_resume_handles:
                                            logger.warning("[GEMINI BRIDGE] Known-invalid resume handle; starting fresh session")
                                            resumption.pop("handle", None)
                                            if not resumption:
                                                setup.pop("sessionResumption", None)
                                            outgoing = json.dumps(parsed, separators=(",", ":"), ensure_ascii=False)
                        except (TypeError, json.JSONDecodeError):
                            pass
                        await gemini_ws.send(outgoing)
                        last_activity = time.monotonic()
                    elif message.get("bytes") is not None:
                        raw_bytes = message["bytes"]
                        try:
                            text_frame = raw_bytes.decode("utf-8")
                            if text_frame.lstrip().startswith("{"):
                                await gemini_ws.send(text_frame)
                            else:
                                await gemini_ws.send(raw_bytes)
                        except UnicodeDecodeError:
                            await gemini_ws.send(raw_bytes)
                        last_activity = time.monotonic()

            async def keepalive_to_gemini():
                nonlocal last_activity
                while True:
                    await asyncio.sleep(15.0)
                    # Only send keepalive when completely idle (never during Gemini call/speech/tool use)
                    if setup_done and not gemini_busy and (time.monotonic() - last_activity >= KEEPALIVE_IDLE_SECONDS):
                        await gemini_ws.send(_SILENT_PCM_100MS_JSON)
                        last_activity = time.monotonic()
                        logger.info("[GEMINI BRIDGE] Idle 90s -> sent 100ms silent keepalive")

            async def gemini_to_esp():
                nonlocal setup_done, gemini_busy, last_activity
                pcm_accumulator = bytearray()
                try:
                    async for message in gemini_ws:
                        last_activity = time.monotonic()
                        text_msg = None
                        if isinstance(message, bytes):
                            try:
                                decoded_str = message.decode("utf-8")
                                if decoded_str.strip().startswith("{"):
                                    text_msg = decoded_str
                            except UnicodeDecodeError:
                                text_msg = None
                            if text_msg is None:
                                if len(message) >= 4:
                                    gemini_busy = True
                                    await websocket.send_bytes(message)
                                continue
                        else:
                            text_msg = message

                        stripped = text_msg.strip()
                        if not stripped or stripped == "{}":
                            continue
                        try:
                            payload = json.loads(stripped)
                        except (TypeError, json.JSONDecodeError):
                            continue

                        if "error" in payload:
                            gemini_busy = False
                            err_text = json.dumps(payload["error"], ensure_ascii=False).lower()
                            if ("requested entity was not found" in err_text or
                                    "already connected to an existing client" in err_text):
                                if current_resume_handle:
                                    _invalid_resume_handles.add(current_resume_handle)
                                    if len(_invalid_resume_handles) > 32:
                                        _invalid_resume_handles.clear()
                                logger.warning("[GEMINI BRIDGE] Gemini rejected the resume/session; next reconnect will use a fresh session")
                            logger.error("[GEMINI BRIDGE] Google API error: %s", payload["error"])
                            await websocket.send_text(stripped)
                            continue

                        if "setupComplete" in payload:
                            setup_done = True
                            gemini_busy = False
                            logger.info("[GEMINI BRIDGE] setupComplete -> ESP32")
                            await websocket.send_text(stripped)
                            continue

                        if "toolCall" in payload:
                            gemini_busy = True

                        sc = payload.get("serverContent") or {}
                        if sc.get("interrupted"):
                            gemini_busy = False
                            pcm_accumulator.clear()
                            control_json = _build_lightweight_control_json(payload)
                            if control_json:
                                await websocket.send_text(control_json)
                            logger.info("[GEMINI BRIDGE] interruption forwarded; stale PCM discarded")
                            continue

                        is_turn_complete = bool(sc.get("turnComplete"))
                        if sc.get("outputTranscription"):
                            gemini_busy = True

                        # Forward control/transcript before audio EXCEPT on turnComplete
                        # (on turnComplete, flush final PCM first so ESP32 never drops trailing words)
                        control_json = _build_lightweight_control_json(payload)
                        if control_json and not is_turn_complete:
                            await websocket.send_text(control_json)

                        audio_payloads = list(dict.fromkeys(_find_audio_payloads(payload)))
                        if audio_payloads:
                            gemini_busy = True

                        for audio_b64, mime in audio_payloads:
                            try:
                                pcm = base64.b64decode(audio_b64, validate=False)
                            except Exception as exc:
                                logger.warning("[GEMINI BRIDGE] Audio base64 decode failed: %s", exc)
                                continue

                            if len(pcm) >= 2:
                                if len(pcm) & 1:
                                    pcm = pcm[:-1]
                                pcm_accumulator.extend(pcm)

                                while len(pcm_accumulator) >= 2048:
                                    chunk = bytes(pcm_accumulator[:2048])
                                    del pcm_accumulator[:2048]
                                    await websocket.send_bytes(chunk)

                        if is_turn_complete:
                            if pcm_accumulator:
                                even_len = len(pcm_accumulator) & ~1
                                if even_len:
                                    await websocket.send_bytes(bytes(pcm_accumulator[:even_len]))
                                pcm_accumulator.clear()
                            if control_json:
                                await websocket.send_text(control_json)
                            gemini_busy = False
                except websockets.exceptions.ConnectionClosed as exc:
                    reason = str(getattr(exc, "reason", "") or "")
                    code = getattr(exc, "code", None)
                    reason_lower = reason.lower()
                    if code == 1008 and (
                        "requested entity was not found" in reason_lower or
                        "already connected to an existing client" in reason_lower
                    ):
                        if current_resume_handle:
                            _invalid_resume_handles.add(current_resume_handle)
                            if len(_invalid_resume_handles) > 32:
                                _invalid_resume_handles.clear()
                        logger.warning(
                            "[GEMINI BRIDGE] Gemini closed with policy code %s (%s); invalidated current resume handle",
                            code, reason,
                        )
                    raise

            forward_tasks = [
                asyncio.create_task(esp_to_gemini(), name="esp_to_gemini"),
                asyncio.create_task(gemini_to_esp(), name="gemini_to_esp"),
                asyncio.create_task(keepalive_to_gemini(), name="keepalive_to_gemini"),
            ]
            try:
                done, pending = await asyncio.wait(
                    forward_tasks,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for task in forward_tasks:
                    if not task.done():
                        task.cancel()
                task_results = await asyncio.gather(*forward_tasks, return_exceptions=True)

            for task, result in zip(forward_tasks, task_results):
                if isinstance(result, asyncio.CancelledError):
                    continue
                if isinstance(result, WebSocketDisconnect):
                    logger.info("[GEMINI BRIDGE] ESP32 WebSocket disconnected")
                elif isinstance(result, BaseException):
                    bridge_failed = True
                    logger.warning(
                        "[GEMINI BRIDGE] %s ended with %s: %s",
                        task.get_name(),
                        type(result).__name__,
                        result,
                    )

            if bridge_failed:
                try:
                    await websocket.close(code=1012, reason="Gemini Live connection ended; reconnect")
                except Exception:
                    pass

    except WebSocketDisconnect:
        logger.info("[GEMINI BRIDGE] ESP32 disconnected")
    except asyncio.CancelledError:
        logger.info("[GEMINI BRIDGE] Older bridge cancelled cleanly during reconnect")
        return
    except Exception as exc:
        logger.exception("[GEMINI BRIDGE] Bridge error: %s", exc)
        try:
            await websocket.close(code=1012, reason="Gemini Live bridge restarting")
        except Exception:
            pass
    finally:
        logger.info("[GEMINI BRIDGE] Session closed")
        if _active_bridge_task is current_task:
            _active_bridge_task = None
            _active_bridge_websocket = None


# ============================================================
# 🔐 GOD'S EYE PASSCODE AUTH (.env)
# ============================================================
GOD_MODE_PASSCODE = os.getenv("GOD_MODE_PASSCODE", "").strip().lower()
if not GOD_MODE_PASSCODE:
    logger.warning("⚠️ GOD_MODE_PASSCODE is not set in .env! God Mode auth will deny all attempts.")


class GodAuthRequest(BaseModel):
    passcode: str = ""


@app.post("/api/godseye/verify")
async def verify_god_mode_passcode(req: GodAuthRequest):
    if not GOD_MODE_PASSCODE:
        return {"authorized": False, "error": "GOD_MODE_PASSCODE not configured on server"}

    spoken = (req.passcode or "").strip().lower()
    pattern = rf"(?<!\w){re.escape(GOD_MODE_PASSCODE)}(?!\w)"
    authorized = bool(spoken and re.search(pattern, spoken))
    logger.info("[GOD AUTH] Verification attempt: %s", "AUTHORIZED" if authorized else "DENIED")
    return {"authorized": authorized}


# ============================================================
# ⚙️ GLOBAL CONFIG & SCIENCE ENGINE
# ============================================================
DEFAULT_CITY = os.getenv("DEFAULT_CITY", "Barasat")
DEFAULT_PIN = os.getenv("DEFAULT_PIN", "700124")


@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check():
    return {"status": "ok", "role": "Data API Hub for Gemini Live"}


NASA_API_KEY = os.getenv("NASA_API_KEY", "DEMO_KEY")
NASA_BASE_URL = "https://api.nasa.gov"
OPEN_METEO_GEOCODING = "https://geocoding-api.open-meteo.com/v1/search"
OPEN_METEO_FORECAST = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_AIR = "https://air-quality-api.open-meteo.com/v1/air-quality"
USGS_EQ = "https://earthquake.usgs.gov/fdsnws/event/1/query"
JPL_SBDB = "https://ssd-api.jpl.nasa.gov/sbdb.api"
EXOPLANET_TAP = "https://exoplanetarchive.ipac.caltech.edu/TAP/sync"

try:
    from pygeomag import GeoMag
    geomag_model = GeoMag()
    logger.info("[SCIENCE] WMM2025 magnetic model loaded.")
except Exception as exc:
    geomag_model = None
    logger.warning(f"[SCIENCE] pygeomag/WMM unavailable: {exc}")


async def science_get_json(url: str, params=None, timeout: float=20.0):
    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
        response = await client.get(url, params=params or {})
        response.raise_for_status()
        return response.json()


async def geocode_place(place: str):
    place = (place or "").strip()
    if not place:
        raise HTTPException(status_code=400, detail="Place/city is required")
    data = await science_get_json(
        OPEN_METEO_GEOCODING,
        {"name": place, "count": 1, "language": "en", "format": "json"}
    )
    results = data.get("results") or []
    if not results:
        raise HTTPException(status_code=404, detail=f"Location not found: {place}")
    r = results[0]
    return {
        "name": r.get("name"),
        "country": r.get("country"),
        "country_code": r.get("country_code"),
        "admin1": r.get("admin1"),
        "latitude": r.get("latitude"),
        "longitude": r.get("longitude"),
        "timezone": r.get("timezone"),
        "elevation_m": r.get("elevation"),
    }


@app.get("/api/science/status")
async def science_status():
    return {
        "space": True,
        "nasa_api": True,
        "nasa_key_mode": "custom" if NASA_API_KEY != "DEMO_KEY" else "DEMO_KEY",
        "earth_weather": True,
        "earth_air_quality": True,
        "earthquakes": True,
        "magnetic_field": geomag_model is not None,
        "wmm_model": "WMM2025" if geomag_model is not None else None,
        "india_data": True,
        "isro_bhoonidhi": bool(BHOONIDHI_USER_ID and BHOONIDHI_PASSWORD),
        "isro_vedas": bool(VEDAS_API_KEY)
    }


@app.get("/api/science/nasa/apod")
async def nasa_apod(date: str | None=None):
    params = {"api_key": NASA_API_KEY}
    if date:
        params["date"] = date
    return await science_get_json(f"{NASA_BASE_URL}/planetary/apod", params)


@app.get("/api/science/nasa/solar")
async def nasa_solar(days: int=7):
    days = max(1, min(days, 30))
    from datetime import datetime, timedelta, timezone
    end = datetime.now(timezone.utc).date()
    start = end - timedelta(days=days - 1)
    params = {"startDate": start.isoformat(), "endDate": end.isoformat(), "api_key": NASA_API_KEY}
    results = {}
    for name, path in {
        "solar_flares": "FLR",
        "coronal_mass_ejections": "CME",
        "geomagnetic_storms": "GST",
        "solar_energetic_particles": "SEP",
        "high_speed_streams": "HSS",
    }.items():
        try:
            results[name] = await science_get_json(f"{NASA_BASE_URL}/DONKI/{path}", params)
        except Exception as exc:
            results[name] = {"error": str(exc)}
    return {"start": start.isoformat(), "end": end.isoformat(), **results}


@app.get("/api/science/nasa/neo")
async def nasa_neo(days: int=3):
    days = max(1, min(days, 7))
    from datetime import datetime, timedelta, timezone
    start = datetime.now(timezone.utc).date()
    end = start + timedelta(days=days - 1)
    return await science_get_json(
        f"{NASA_BASE_URL}/neo/rest/v1/feed",
        {"start_date": start.isoformat(), "end_date": end.isoformat(), "api_key": NASA_API_KEY}
    )


@app.get("/api/science/nasa/body")
async def nasa_body(name: str):
    if not name.strip():
        raise HTTPException(status_code=400, detail="name is required")
    return await science_get_json(
        JPL_SBDB,
        {"sstr": name.strip(), "phys-par": "1", "full-prec": "1"}
    )


@app.get("/api/science/nasa/exoplanets")
async def nasa_exoplanets(habitable_only: bool=False, limit: int=10):
    limit = max(1, min(limit, 50))
    columns = "pl_name,hostname,pl_rade,pl_bmasse,pl_orbper,pl_eqt,st_teff,sy_dist,discoverymethod"
    where = "pl_name is not null"
    if habitable_only:
        where += " and pl_eqt between 200 and 350 and pl_rade between 0.5 and 2.0"
    query = f"select top {limit} {columns} from pscomppars where {where} order by pl_eqt"
    return await science_get_json(EXOPLANET_TAP, {"query": query, "format": "json"}, timeout=30.0)


@app.get("/api/science/nasa/eclipses")
async def nasa_eclipses(limit: int=8):
    from datetime import datetime, timezone
    limit = max(1, min(limit, 20))
    events = [
        {"date":"2027-02-06", "type":"Annular Solar Eclipse", "greatest_utc":"16:00:48", "magnitude":0.9281, "duration":"07m51s", "region":"South America, Antarctica, western and southern Africa"},
        {"date":"2027-02-20", "type":"Penumbral Lunar Eclipse", "greatest_utc":"23:13:00", "region":"Americas, Europe, Africa, Asia, Australia, Antarctica"},
        {"date":"2027-07-18", "type":"Penumbral Lunar Eclipse", "greatest_utc":"16:03:00", "region":"Very limited visibility; mainly Pacific-region areas"},
        {"date":"2027-08-02", "type":"Total Solar Eclipse", "greatest_utc":"10:07:50", "magnitude":1.0790, "duration":"06m23s", "region":"North Africa, Europe, Middle East and parts of western/southern Asia"},
        {"date":"2027-08-17", "type":"Penumbral Lunar Eclipse", "greatest_utc":"07:14:59", "region":"Broad regions of the world; visibility depends on local night"},
        {"date":"2028-01-26", "type":"Annular Solar Eclipse", "greatest_utc":"15:08:59", "magnitude":0.9208, "duration":"10m27s", "region":"The Americas, western Europe and northwest Africa"},
        {"date":"2028-07-22", "type":"Total Solar Eclipse", "greatest_utc":"02:56:40", "magnitude":1.0560, "duration":"05m10s", "region":"Southeast Asia, Indonesia, Australia and New Zealand"},
        {"date":"2029-01-14", "type":"Partial Solar Eclipse", "greatest_utc":"17:13:48", "magnitude":0.8714, "region":"Northern regions of the Americas"},
    ]
    now = datetime.now(timezone.utc)
    future = []
    for e in events:
        try:
            dt = datetime.fromisoformat(e["date"] + "T" + e["greatest_utc"] + "+00:00")
            if dt >= now:
                future.append({**e, "greatest_iso_utc": dt.isoformat()})
        except Exception:
            future.append(e)
    return {"success": True, "source":"NASA GSFC Eclipse Web Site", "timezone":"UTC", "eclipses":future[:limit], "note":"Greatest-eclipse times are global UTC/UT predictions, not local visibility times."}


@app.get("/api/science/time")
async def science_time(city: str="Barasat"):
    from datetime import datetime, timezone
    loc = await geocode_place(city)
    now_utc = datetime.now(timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        local = now_utc.astimezone(ZoneInfo(loc.get("timezone") or "Asia/Kolkata"))
    except Exception:
        local = now_utc
    return {
        "success": True,
        "location": loc,
        "timezone": loc.get("timezone") or "Asia/Kolkata",
        "utc": now_utc.isoformat(),
        "local": local.isoformat(),
        "formatted": local.strftime("%A, %d %B %Y, %I:%M:%S %p"),
        "default_location": city.lower() == DEFAULT_CITY.lower(),
        "pin": DEFAULT_PIN if city.lower() == DEFAULT_CITY.lower() else None,
    }


@app.get("/api/science/earth/weather")
async def earth_weather(city: str="Barasat", forecast_days: int=3):
    loc = await geocode_place(city)
    forecast_days = max(1, min(forecast_days, 14))
    params = {
        "latitude": loc["latitude"],
        "longitude": loc["longitude"],
        "current": ",".join([
            "temperature_2m", "relative_humidity_2m", "apparent_temperature",
            "precipitation", "rain", "weather_code", "cloud_cover",
            "pressure_msl", "surface_pressure", "wind_speed_10m", "wind_direction_10m"
        ]),
        "hourly": ",".join([
            "temperature_2m", "relative_humidity_2m", "precipitation_probability",
            "precipitation", "cloud_cover", "wind_speed_10m", "uv_index"
        ]),
        "daily": ",".join([
            "weather_code", "temperature_2m_max", "temperature_2m_min",
            "precipitation_sum", "rain_sum", "wind_speed_10m_max",
            "sunrise", "sunset", "uv_index_max"
        ]),
        "forecast_days": forecast_days,
        "timezone": "auto",
    }
    data = await science_get_json(OPEN_METEO_FORECAST, params)
    return {"location": loc, "weather": data}


@app.get("/api/science/earth/air")
async def earth_air(city: str="Barasat", forecast_days: int=1):
    loc = await geocode_place(city)
    forecast_days = max(1, min(forecast_days, 5))
    params = {
        "latitude": loc["latitude"],
        "longitude": loc["longitude"],
        "current": ",".join([
            "european_aqi", "us_aqi", "pm10", "pm2_5", "carbon_monoxide",
            "nitrogen_dioxide", "sulphur_dioxide", "ozone", "dust", "uv_index"
        ]),
        "hourly": ",".join([
            "european_aqi", "us_aqi", "pm10", "pm2_5", "ozone", "nitrogen_dioxide"
        ]),
        "forecast_days": forecast_days,
        "timezone": "auto",
    }
    data = await science_get_json(OPEN_METEO_AIR, params)
    return {"location": loc, "air_quality": data}


@app.get("/api/science/earth/earthquakes")
async def earth_earthquakes(min_magnitude: float=2.5, days: int=7, india_only: bool=False):
    from datetime import datetime, timedelta, timezone
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=max(1, min(days, 30)))
    params = {
        "format": "geojson",
        "starttime": start.date().isoformat(),
        "endtime": end.date().isoformat(),
        "minmagnitude": max(0, min(min_magnitude, 9.9)),
        "orderby": "time",
        "limit": 100,
    }
    if india_only:
        params.update({"minlatitude": 6, "maxlatitude": 37, "minlongitude": 68, "maxlongitude": 98})
    return await science_get_json(USGS_EQ, params, timeout=30.0)


@app.get("/api/science/earth/magnetic")
async def earth_magnetic(lat: float, lon: float, alt_km: float=0.0):
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise HTTPException(status_code=400, detail="Latitude/longitude out of range")
    if geomag_model is None:
        raise HTTPException(status_code=503, detail="WMM2025 model is not installed")
    try:
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        decimal_year = now.year + ((now.timetuple().tm_yday - 1) / 365.25)
        r = geomag_model.calculate(glat=lat, glon=lon, alt=alt_km, time=decimal_year)
        return {
            "model": "WMM2025",
            "validity": "2025-2030",
            "latitude": lat,
            "longitude": lon,
            "altitude_km": alt_km,
            "decimal_year": decimal_year,
            "total_intensity_nT": getattr(r, "f", None),
            "horizontal_intensity_nT": getattr(r, "h", None),
            "north_component_nT": getattr(r, "x", None),
            "east_component_nT": getattr(r, "y", None),
            "vertical_component_nT": getattr(r, "z", None),
            "declination_deg": getattr(r, "d", None),
            "inclination_deg": getattr(r, "i", None),
            "warning": "WMM models the main geomagnetic field; solar storms can cause real-time deviations.",
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Magnetic calculation failed: {exc}")


@app.get("/api/science/earth/habitability")
async def earth_habitability(city: str="Barasat"):
    loc = await geocode_place(city)
    weather = await earth_weather(city, 1)
    air = await earth_air(city, 1)
    current = weather.get("weather", {}).get("current", {})
    aq = air.get("air_quality", {}).get("current", {})
    temp = current.get("temperature_2m")
    us_aqi = aq.get("us_aqi")

    score = 50.0
    reasons = []
    if isinstance(temp, (int, float)):
        if 10 <= temp <= 30:
            score += 25; reasons.append("current temperature is within a broad human-comfort range")
        elif 0 <= temp <= 40:
            score += 10; reasons.append("current temperature is within a broader survivable range")
        else:
            score -= 10; reasons.append("current temperature is outside the broad comfort range")
    if isinstance(us_aqi, (int, float)):
        if us_aqi <= 50:
            score += 20; reasons.append("air quality is currently good")
        elif us_aqi <= 100:
            score += 10; reasons.append("air quality is currently moderate")
        elif us_aqi > 150:
            score -= 15; reasons.append("air pollution is currently high")
    score = max(0, min(100, round(score, 1)))
    return {
        "location": loc,
        "score": score,
        "interpretation": "heuristic present-condition score, not a scientific probability of life",
        "reasons": reasons,
        "temperature_c": temp,
        "us_aqi": us_aqi,
        "note": "Actual habitability and presence of life require many more variables, including water, chemistry, ecology, and long-term climate.",
    }


@app.get("/api/science/india/snapshot")
async def india_snapshot(city: str="Barasat"):
    loc = await geocode_place(city)
    weather, air, quakes, magnetic = await asyncio.gather(
        earth_weather(city, 3),
        earth_air(city, 1),
        earth_earthquakes(3.0, 7, True),
        earth_magnetic(loc["latitude"], loc["longitude"], 0.0),
        return_exceptions=True,
    )
    return {
        "country": "India",
        "city": loc,
        "weather": weather if not isinstance(weather, Exception) else {"error": str(weather)},
        "air_quality": air if not isinstance(air, Exception) else {"error": str(air)},
        "recent_earthquakes": quakes if not isinstance(quakes, Exception) else {"error": str(quakes)},
        "magnetic_field": magnetic if not isinstance(magnetic, Exception) else {"error": str(magnetic)},
        "isro_sources": {
            "mosdac": "https://www.mosdac.gov.in/",
            "isro_science_data": "https://www.isro.gov.in/Sciencedata.html",
        },
    }


BHOONIDHI_API_BASE = os.getenv("BHOONIDHI_API_BASE", "https://bhoonidhi-api.nrsc.gov.in").rstrip("/")
BHOONIDHI_USER_ID = os.getenv("BHOONIDHI_USER_ID", "").strip()
BHOONIDHI_PASSWORD = os.getenv("BHOONIDHI_PASSWORD", "")
BHOONIDHI_TOKEN = os.getenv("BHOONIDHI_ACCESS_TOKEN", "").strip()
BHOONIDHI_REFRESH_TOKEN = os.getenv("BHOONIDHI_REFRESH_TOKEN", "").strip()

VEDAS_API_KEY = os.getenv("VEDAS_API_KEY", "").strip()
VEDAS_WMS_URL = os.getenv("VEDAS_WMS_URL", "https://vedas.sac.gov.in/vapi/ridam_server3/wms/").strip()

_bhoonidhi_access_token = BHOONIDHI_TOKEN or None
_bhoonidhi_refresh_token = BHOONIDHI_REFRESH_TOKEN or None
_bhoonidhi_token_expires_at = 0.0
_bhoonidhi_auth_lock = asyncio.Lock()


async def _bhoonidhi_token(force_refresh: bool=False):
    global _bhoonidhi_access_token, _bhoonidhi_refresh_token, _bhoonidhi_token_expires_at
    async with _bhoonidhi_auth_lock:
        if (not force_refresh and _bhoonidhi_access_token and time.time() < (_bhoonidhi_token_expires_at - 60)):
            return _bhoonidhi_access_token
        if not BHOONIDHI_USER_ID or not BHOONIDHI_PASSWORD:
            raise HTTPException(status_code=503, detail="Bhoonidhi credentials are not configured.")
        payload = {"userId": BHOONIDHI_USER_ID, "password": BHOONIDHI_PASSWORD, "grant_type": "refresh_token" if _bhoonidhi_refresh_token else "password"}
        if _bhoonidhi_refresh_token: payload["refresh_token"] = _bhoonidhi_refresh_token
        async with httpx.AsyncClient(follow_redirects=True, timeout=25.0) as client:
            response = await client.post(f"{BHOONIDHI_API_BASE}/auth/token", json=payload)
        if response.status_code != 200 and _bhoonidhi_refresh_token:
            payload = {"userId": BHOONIDHI_USER_ID, "password": BHOONIDHI_PASSWORD, "grant_type": "password"}
            async with httpx.AsyncClient(follow_redirects=True, timeout=25.0) as client:
                response = await client.post(f"{BHOONIDHI_API_BASE}/auth/token", json=payload)
        if response.status_code != 200: raise HTTPException(status_code=response.status_code, detail=f"Bhoonidhi authentication failed: {response.text[:1000]}")
        data = response.json()
        _bhoonidhi_access_token = str(data.get("access_token") or "").strip()
        _bhoonidhi_refresh_token = str(data.get("refresh_token") or _bhoonidhi_refresh_token or "").strip()
        _bhoonidhi_token_expires_at = time.time() + max(60, int(data.get("expires_in") or 1200))
        if not _bhoonidhi_access_token: raise HTTPException(status_code=502, detail="Bhoonidhi returned no access token.")
        return _bhoonidhi_access_token


async def bhoonidhi_request(method: str, path: str, *, params=None, json_body=None, timeout: float=30.0):
    token = await _bhoonidhi_token()
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
        response = await client.request(method, f"{BHOONIDHI_API_BASE}{path}", params=params, json=json_body, headers=headers)
        if response.status_code == 401:
            token = await _bhoonidhi_token(force_refresh=True)
            headers["Authorization"] = f"Bearer {token}"
            response = await client.request(method, f"{BHOONIDHI_API_BASE}{path}", params=params, json=json_body, headers=headers)
    if response.status_code >= 400:
        try: detail = response.json()
        except Exception: detail = response.text[:1500]
        raise HTTPException(status_code=response.status_code, detail=detail)
    content_type = response.headers.get("content-type", "")
    if "application/json" in content_type: return response.json()
    return response.content


@app.get("/api/science/isro/status")
async def isro_status():
    return {
        "success": True,
        "api": "ISRO",
        "bhoonidhi": {"configured": bool(BHOONIDHI_USER_ID and BHOONIDHI_PASSWORD), "base_url": BHOONIDHI_API_BASE, "token_cached": bool(_bhoonidhi_access_token)},
        "vedas": {"configured": bool(VEDAS_API_KEY), "wms_url": VEDAS_WMS_URL},
    }


@app.get("/api/science/isro/bhoonidhi/collections")
async def bhoonidhi_collections():
    data = await bhoonidhi_request("GET", "/data/collections")
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/collection/{collection_id}")
async def bhoonidhi_collection(collection_id: str):
    data = await bhoonidhi_request("GET", f"/data/collections/{urllib.parse.quote(collection_id.strip(), safe='')}")
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/items/{collection_id}")
async def bhoonidhi_items(collection_id: str, limit: int=10):
    data = await bhoonidhi_request("GET", f"/data/collections/{urllib.parse.quote(collection_id.strip(), safe='')}/items", params={"limit": max(1, min(limit, 100))})
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/search")
async def bhoonidhi_search(collection: str | None=None, bbox: str | None=None, datetime_range: str | None=None, limit: int=10):
    params = {"limit": max(1, min(limit, 100))}
    if collection: params["collections"] = collection
    if datetime_range: params["datetime"] = datetime_range
    if bbox: params["bbox"] = bbox
    data = await bhoonidhi_request("GET", "/data/search", params=params, timeout=40.0)
    return {"success": True, "api": "Bhoonidhi", "category": "isro_earth_observation", "data": data}


async def science_query_with_isro(q: str, city: str="Barasat"):
    text = (q or "").strip().lower()
    isro_terms = [
        "isro", "bhoonidhi", "vedas", "nisar", "earth observation",
        "satellite image", "satellite imagery", "remote sensing",
        "ndvi", "vegetation index", "sentinel satellite", "cartosat",
        "oceansat", "resourcesat", "eos-04", "eos 04", "indian satellite",
    ]
    if not any(term in text for term in isro_terms):
        return None

    if any(term in text for term in ["vedas", "ndvi", "vegetation", "satellite image", "satellite imagery"]):
        try:
            loc = await geocode_place(city)
            delta = 0.25
            bbox = f"{loc['longitude']-delta},{loc['latitude']-delta},{loc['longitude']+delta},{loc['latitude']+delta}"
            return {
                "success": True,
                "api": "VEDAS",
                "category": "earth_observation",
                "answer": f"VEDAS Earth-observation imagery is available for {city}. I can use its Sentinel-2 NDVI imagery service for this area."
            }
        except Exception as exc:
            logger.warning(f"[VEDAS] Query failed: {exc}")

    collection = None
    if "nisar" in text:
        collection = "NISAR_SSAR_RSLC"
    elif "sentinel" in text:
        collection = "Sentinel-1A_SAR-IW_GRD"

    try:
        await bhoonidhi_search(collection=collection, limit=5)
        return {
            "success": True,
            "api": "Bhoonidhi",
            "category": "isro_earth_observation",
            "answer": "Bhoonidhi has returned ISRO/NRSC Earth-observation satellite products matching the request."
        }
    except Exception as exc:
        logger.warning(f"[BHOONIDHI] Query failed: {exc}")
        return {
            "success": False,
            "api": "Bhoonidhi",
            "category": "isro_earth_observation",
            "answer": f"I could not access Bhoonidhi right now: {exc}"
        }


@app.get("/api/science/query")
async def science_query(q: str, city: str="Barasat"):
    text = (q or "").strip().lower()
    if not text:
        raise HTTPException(status_code=400, detail="q is required")

    isro_result = await science_query_with_isro(text, city)
    if isro_result is not None:
        return isro_result

    if any(k in text for k in ["apod", "picture of the day", "astronomy picture", "space picture"]):
        try:
            data = await nasa_apod()
            title = data.get("title", "Astronomy Picture of the Day")
            explanation = data.get("explanation", "")
            short_expl = (explanation[:240] + "...") if len(explanation) > 240 else explanation
            answer = f"Today's NASA Astronomy Picture of the Day is titled '{title}'. {short_expl}"
        except Exception:
            answer = "I could not retrieve today's NASA Astronomy Picture of the Day."
        return {"success": True, "category": "apod", "api": "NASA APOD", "answer": answer}

    if any(k in text for k in ["comet", "small body", "jpl body", "asteroid info", "asteroid details", "halley"]):
        body_name = "1P/Halley"
        words = text.split()
        for idx, w in enumerate(words):
            if w in ["comet", "asteroid"] and idx + 1 < len(words):
                candidate = " ".join(words[idx + 1:]).strip("?., ")
                if candidate:
                    body_name = candidate
                    break
        try:
            data = await nasa_body(body_name)
            fullname = data.get("object", {}).get("fullname", body_name)
            answer = f"NASA JPL Small-Body Database record for {fullname} is verified and loaded."
        except Exception:
            answer = f"I checked the NASA JPL Small-Body Database for {body_name}, but could not find a matching object."
        return {"success": True, "category": "small_body", "api": "NASA JPL", "answer": answer}

    if any(k in text for k in ["science status", "sensor status", "science health"]):
        return {
            "success": True,
            "category": "status",
            "api": "DataHub",
            "answer": "Science Engine API Hub is online and ready for Gemini tool calling."
        }

    if any(k in text for k in ["solar eclipse", "lunar eclipse", "next eclipse", "upcoming eclipse", "eclipse date"]):
        data = await nasa_eclipses(8)
        events = data.get("eclipses", [])
        if events:
            e = events[0]
            answer = f"The next listed eclipse is a {e.get('type')} on {e.get('date')} at about {e.get('greatest_utc')} UTC. {e.get('region','')}"
        else:
            answer = "I could not find a future eclipse in the current NASA calendar."
        return {"success": True, "category": "eclipse", "api": "NASA", "answer": answer}

    if any(k in text for k in ["current time", "local time", "what time", "clock time", "time in"]):
        data = await science_time(city)
        return {"success": True, "category": "time", "api": "Open-Meteo", "answer": f"The current local time in {city} is {data['formatted']}."}

    if any(k in text for k in ["solar flare", "solar activity", "cme", "coronal mass", "geomagnetic storm", "space weather"]):
        data = await nasa_solar(7)
        flares = data.get("solar_flares", []) if isinstance(data, dict) else []
        cmes = data.get("coronal_mass_ejections", []) if isinstance(data, dict) else []
        storms = data.get("geomagnetic_storms", []) if isinstance(data, dict) else []
        answer = f"In the last seven days, NASA DONKI reports {len(flares)} solar flares, {len(cmes)} coronal mass ejections, and {len(storms)} geomagnetic storm records."
        return {"success": True, "category": "space_weather", "api": "NASA", "answer": answer}

    if any(k in text for k in ["asteroid", "near earth object", "neo"]):
        data = await nasa_neo(3)
        count = sum(len(v) for v in data.get("near_earth_objects", {}).values()) if isinstance(data, dict) else 0
        answer = f"NASA's near Earth object feed contains {count} asteroid close-approach records for the next three days."
        return {"success": True, "category": "asteroids", "api": "NASA", "answer": answer}

    if any(k in text for k in ["exoplanet", "habitable planet", "habitable exoplanet"]):
        data = await nasa_exoplanets(True, 10)
        answer = f"NASA's Exoplanet Archive returned {len(data) if isinstance(data, list) else 0} candidate records matching the broad temperature, radius, and size filter."
        return {"success": True, "category": "exoplanets", "api": "NASA", "answer": answer}

    if any(k in text for k in ["magnetic field", "geomagnetic", "magnetic strength", "magnetic declination"]):
        loc = await geocode_place(city)
        data = await earth_magnetic(loc["latitude"], loc["longitude"], 0.0)
        answer = (
            f"At {loc['name']}, the WMM2025 model estimates total magnetic intensity at "
            f"{data['total_intensity_nT']:.0f} nanotesla, declination {data['declination_deg']:.2f} degrees."
        )
        return {"success": True, "category": "magnetic_field", "api": "WMM2025", "answer": answer}

    if any(k in text for k in ["aqi", "air quality", "pollution", "pm2.5"]):
        data = await earth_air(city, 1)
        cur = data.get("air_quality", {}).get("current", {})
        answer = f"The current US AQI for {city} is {cur.get('us_aqi', 'unavailable')}, with PM2.5 at {cur.get('pm2_5', 'unavailable')} ug/m3."
        return {"success": True, "category": "air_quality", "api": "Open-Meteo", "answer": answer}

    if any(k in text for k in ["weather", "temperature", "forecast", "rain", "humidity", "wind"]):
        data = await earth_weather(city, 3)
        cur = data.get("weather", {}).get("current", {})
        answer = f"In {city}, the current temperature is {cur.get('temperature_2m', 'unavailable')} degrees Celsius, humidity is {cur.get('relative_humidity_2m', 'unavailable')} percent."
        return {"success": True, "category": "weather", "api": "Open-Meteo", "answer": answer}

    if any(k in text for k in ["earthquake", "earthquakes", "quake", "seismic"]):
        data = await earth_earthquakes(3.0, 7, True)
        features = data.get("features", []) if isinstance(data, dict) else []
        answer = f"USGS lists {len(features)} earthquakes of magnitude 3 or greater inside the approximate India bounding box during the last seven days."
        return {"success": True, "category": "earthquakes", "api": "USGS", "answer": answer}

    if "india" in text or "indian" in text:
        data = await india_snapshot(city)
        answer = f"I can provide India's live science snapshot for {city}, including weather, air quality, and recent earthquakes."
        return {"success": True, "category": "india", "api": "Open-Meteo + USGS", "answer": answer}

    return {
        "success": False,
        "category": "unknown",
        "api": "Router",
        "answer": "Data API Hub is ready for tool calling.",
    }


GEMINI_GODS_EYE_KEY = os.getenv("GEMINI_GODS_EYE_KEY", "").strip()
GODS_EYE_TEXT_MODEL = os.getenv("GODS_EYE_TEXT_MODEL", "gemini-3.5-flash-lite")
if GEMINI_GODS_EYE_KEY:
    gods_eye_client = genai.Client(api_key=GEMINI_GODS_EYE_KEY)
else:
    gods_eye_client = None
    logger.warning("❌ GEMINI_GODS_EYE_KEY is missing in .env!")


async def fetch_active_flights(city: str):
    try:
        loc = await geocode_place(city)
        lat = loc["latitude"]
        lon = loc["longitude"]

        lamin = lat - 0.5
        lamax = lat + 0.5
        lomin = lon - 0.5
        lomax = lon + 0.5

        url = f"https://opensky-network.org/api/states/all?lamin={lamin}&lomin={lomin}&lamax={lamax}&lomax={lomax}"

        async with httpx.AsyncClient(timeout=20.0) as client:
            response = await client.get(url)
            if response.status_code != 200:
                return None
            data = response.json()
            states = data.get("states")

            if not states:
                return "No active aircraft detected in the sector."

            flight_info = []
            for state in states[:15]:
                callsign = str(state[1]).strip() or "UNKNOWN"
                country = str(state[2]).strip()
                altitude = str(state[7]) + "m" if state[7] else "UNKNOWN"
                velocity = str(state[9]) + "m/s" if state[9] else "UNKNOWN"
                flight_info.append(f"Callsign: {callsign}, Origin: {country}, Alt: {altitude}, Speed: {velocity}")

            return "\n".join(flight_info)
    except Exception as e:
        logger.error(f"[God's Eye] Flight fetch error: {e}")
        return None


@app.get("/api/godseye/airspace")
async def scan_airspace(city: str="London"):
    if not gods_eye_client:
        return {"success": False, "answer": "God's Eye core offline. Missing Gemini API Key."}

    raw_flight_data = await fetch_active_flights(city)

    if not raw_flight_data or "No active aircraft" in raw_flight_data:
        return {
            "success": True,
            "api": "OpenSky+Gemini",
            "answer": f"God's Eye scan complete. Sector {city.upper()} airspace is currently clear. No active signals detected."
        }

    prompt = f"""
    You are 'God's Eye', a highly advanced, tactical, and robotic surveillance AI.
    Analyze the following raw flight data currently over {city.upper()}.

    Raw Data:
    {raw_flight_data}

    Instructions:
    1. Speak like a military intelligence AI (e.g., J.A.R.V.I.S or God's Eye).
    2. Give a brief, sharp, and intimidating summary of the airspace.
    3. Mention the total number of contacts and highlight 1 or 2 notable ones.
    4. Keep it under 3 sentences. No conversational filler.
    """

    try:
        response = await gods_eye_client.aio.models.generate_content(
            model=GODS_EYE_TEXT_MODEL,
            contents=prompt,
        )
        tactical_report = (response.text or "").replace("*", "").strip()

        return {
            "success": True,
            "api": "OpenSky+Gemini",
            "answer": tactical_report or "God's Eye scan complete."
        }
    except Exception as e:
        logger.error(f"[God's Eye] Gemini Error: {e}")
        return {
            "success": False,
            "answer": "God's Eye cognitive processor error. Unable to analyze airspace."
        }
