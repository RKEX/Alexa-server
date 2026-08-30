import os
from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import Response, HTMLResponse
import edge_tts
import httpx
import urllib.parse
import logging
import asyncio
import uuid
from ytmusicapi import YTMusic
import yt_dlp
from dotenv import load_dotenv
from googleapiclient.discovery import build

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

APPS_SCRIPT_URL = os.getenv("APPS_SCRIPT_URL", "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec")
YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY")
# Azure VM music extractor (yt-dlp + Deno + cookies)
AZURE_MUSIC_SERVER_URL = os.getenv("AZURE_MUSIC_SERVER_URL", "http://172.198.74.80").rstrip("/")

youtube_api = None
if YOUTUBE_API_KEY:
    try:
        youtube_api = build('youtube', 'v3', developerKey=YOUTUBE_API_KEY)
    except Exception as e:
        logger.error(f"❌ YouTube API Error: {e}")

tts_cache = {}
current_remote_song = None

# Remote playback state.
# The ESP32 polls /api/check_remote_command and reports completion to
# /api/remote_playback_finished.  This allows the queue to continue
# automatically instead of relying on browser-side visual timing.
remote_queue = []
remote_queue_index = -1
remote_playing_video_id = None

# The physical ESP32 has no extra mode button, so the web remote controls it.
# Supported modes: "alexa" (normal voice assistant) and "song" (remote music).
device_mode = "alexa"
pending_mode_announcement = None

DEFAULT_CITY = os.getenv("DEFAULT_CITY", "Barasat")
DEFAULT_PIN = os.getenv("DEFAULT_PIN", "700124")

try:
    ytmusic = YTMusic("browser.json")
except:
    ytmusic = None


async def save_to_drive(user_msg: str, ai_msg: str):
    if not user_msg or not user_msg.strip(): return
    if user_msg in ["System Booting", "System Status", "System Ready", "Alarm Triggered"]: return
    try:
        url = f"{APPS_SCRIPT_URL}?action=save_chat&user_msg={urllib.parse.quote(user_msg, safe='')}&ai_msg={urllib.parse.quote(ai_msg, safe='')}"
        async with httpx.AsyncClient(follow_redirects=True, timeout=30.0) as client:
            await client.get(url)
    except: pass


@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check(): return {"status": "ok"}


# ============================================================
# 🌌 SUPER ALEXA — SPACE / EARTH / INDIA SCIENCE ENGINE
# ============================================================
# These endpoints are voice/backend APIs only.  The /remote UI is untouched.
# NASA uses DEMO_KEY by default; set NASA_API_KEY in Render for higher limits.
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
        "isro_vedas": bool(VEDAS_API_KEY),
        "remote_ui_changed": False,
        "tts_changed": False,
        "drive_changed": False,
    }


# ------------------------- NASA: APOD -------------------------
@app.get("/api/science/nasa/apod")
async def nasa_apod(date: str | None=None):
    params = {"api_key": NASA_API_KEY}
    if date:
        params["date"] = date
    return await science_get_json(f"{NASA_BASE_URL}/planetary/apod", params)


# -------------------- NASA: Solar / Space Weather --------------------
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


# ----------------------- NASA: Near Earth Objects -----------------------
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


# ----------------------- NASA/JPL: Solar-system body -----------------------
@app.get("/api/science/nasa/body")
async def nasa_body(name: str):
    if not name.strip():
        raise HTTPException(status_code=400, detail="name is required")
    return await science_get_json(
        JPL_SBDB,
        {"sstr": name.strip(), "phys-par": "1", "full-prec": "1"}
    )


# ----------------------- NASA Exoplanet Archive -----------------------
@app.get("/api/science/nasa/exoplanets")
async def nasa_exoplanets(habitable_only: bool=False, limit: int=10):
    limit = max(1, min(limit, 50))
    # pscomppars is a NASA Exoplanet Archive consolidated table.
    columns = "pl_name,hostname,pl_rade,pl_bmasse,pl_orbper,pl_eqt,st_teff,sy_dist,discoverymethod"
    where = "pl_name is not null"
    if habitable_only:
        # This is a candidate filter, NOT proof of life or habitability.
        where += " and pl_eqt between 200 and 350 and pl_rade between 0.5 and 2.0"
    query = f"select top {limit} {columns} from pscomppars where {where} order by pl_eqt"
    return await science_get_json(
        EXOPLANET_TAP,
        {"query": query, "format": "json"},
        timeout=30.0,
    )


# ----------------------- NASA: Eclipse / Astronomy calendar -----------------------
@app.get("/api/science/nasa/eclipses")
async def nasa_eclipses(limit: int=8):
    """Upcoming eclipse calendar based on NASA GSFC eclipse predictions."""
    from datetime import datetime, timezone
    limit = max(1, min(limit, 20))
    # NASA GSFC catalogue values for the next eclipses from the current 2026 date.
    events = [
        {"date":"2027-02-06", "type":"Annular Solar Eclipse", "greatest_utc":"16:00:48", "magnitude":0.9281, "duration":"07m51s", "region":"South America, Antarctica, western and southern Africa"},
        {"date":"2027-02-02", "type":"Penumbral Lunar Eclipse", "greatest_utc":"23:13:00", "region":"Americas, Europe, Africa, Asia, Australia, Antarctica"},
        {"date":"2027-07-18", "type":"Penumbral Lunar Eclipse", "greatest_utc":"16:03:00", "region":"Very limited visibility; mainly Pacific-region areas"},
        {"date":"2027-08-02", "type":"Total Solar Eclipse", "greatest_utc":"10:07:50", "magnitude":1.0790, "duration":"06m23s", "region":"North Africa, Europe, Middle East and parts of western/southern Asia"},
        {"date":"2027-08-17", "type":"Penumbral Lunar Eclipse", "greatest_utc":"07:14:59", "region":"Broad regions of the world; visibility depends on local night"},
        {"date":"2028-01-26", "type":"Annular Solar Eclipse", "greatest_utc":"15:08:59", "magnitude":0.9208, "duration":"10m27s", "region":"The Americas, western Europe and northwest Africa"},
        {"date":"2028-07-22", "type":"Total Solar Eclipse", "greatest_utc":"02:56:40", "magnitude":1.0560, "duration":"05m10s", "region":"Southeast Asia, Indonesia, Australia and New Zealand"},
        {"date":"2029-01-14", "type":"Partial Solar Eclipse", "greatest_utc":"17:13:48", "magnitude":0.8714, "region":"Northern regions of the Americas"},
    ]
    # Correct the 2027 lunar date from NASA's 2027 catalogue: Feb 20.
    events[1]["date"] = "2027-02-20"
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
    """Current local clock/timezone context for the requested place."""
    from datetime import datetime, timezone
    loc = await geocode_place(city)
    now_utc = datetime.now(timezone.utc)
    # Open-Meteo geocoding provides an IANA timezone for the location.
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


# ----------------------- Earth: Weather -----------------------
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


# ----------------------- Earth: Air Quality -----------------------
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


# ----------------------- Earth: Earthquakes -----------------------
@app.get("/api/science/earth/earthquakes")
async def earth_earthquakes(
    min_magnitude: float=2.5,
    days: int=7,
    india_only: bool=False,
):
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
        # Approximate India bounding box; use for a national overview only.
        params.update({"minlatitude": 6, "maxlatitude": 37, "minlongitude": 68, "maxlongitude": 98})
    return await science_get_json(USGS_EQ, params, timeout=30.0)


# ----------------------- Earth: Magnetic Field / WMM2025 -----------------------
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


# ----------------------- Earth: heuristic habitability -----------------------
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


# ----------------------- India: combined live snapshot -----------------------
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


# ----------------------- Voice-friendly science router -----------------------
@app.get("/api/science/query")
async def science_query(q: str, city: str="Barasat"):
    """Simple voice router for ESP32. Returns concise text plus raw data."""
    text = (q or "").strip().lower()
    if not text:
        raise HTTPException(status_code=400, detail="q is required")

    isro_result = await science_query_with_isro(text, city)
    if isro_result is not None:
        return isro_result

    # Eclipse / astronomy calendar
    if any(k in text for k in ["solar eclipse", "lunar eclipse", "next eclipse", "upcoming eclipse", "eclipse date", "eclipse time", "eclipse"]):
        data = await nasa_eclipses(8)
        events = data.get("eclipses", [])
        if events:
            e = events[0]
            answer = f"The next listed eclipse is a {e.get('type')} on {e.get('date')} at about {e.get('greatest_utc')} UTC. {e.get('region','')}"
        else:
            answer = "I could not find a future eclipse in the current NASA calendar."
        return {"success": True, "category": "eclipse", "api": "NASA", "answer": answer, "data": data}

    if any(k in text for k in ["current time", "local time", "what time", "clock time", "time in"]):
        data = await science_time(city)
        return {"success": True, "category": "time", "api": "Open-Meteo", "answer": f"The current local time in {city} is {data['formatted']}.", "data": data}

    # Space / solar
    if any(k in text for k in ["solar flare", "solar activity", "cme", "coronal mass", "geomagnetic storm", "space weather"]):
        data = await nasa_solar(7)
        flares = data.get("solar_flares", []) if isinstance(data, dict) else []
        cmes = data.get("coronal_mass_ejections", []) if isinstance(data, dict) else []
        storms = data.get("geomagnetic_storms", []) if isinstance(data, dict) else []
        answer = f"In the last seven days, NASA DONKI reports {len(flares)} solar flares, {len(cmes)} coronal mass ejections, and {len(storms)} geomagnetic storm records."
        return {"success": True, "category": "space_weather", "api": "NASA", "answer": answer, "data": data}

    if any(k in text for k in ["asteroid", "near earth object", "neo"]):
        data = await nasa_neo(3)
        count = sum(len(v) for v in data.get("near_earth_objects", {}).values()) if isinstance(data, dict) else 0
        answer = f"NASA's near Earth object feed contains {count} asteroid close-approach records for the next three days."
        return {"success": True, "category": "asteroids", "api": "NASA", "answer": answer, "data": data}

    if any(k in text for k in ["exoplanet", "habitable planet", "habitable exoplanet"]):
        data = await nasa_exoplanets(True, 10)
        answer = f"NASA's Exoplanet Archive returned {len(data) if isinstance(data, list) else 0} candidate records matching the broad temperature, radius, and size filter. This is a screening filter, not proof of habitability or life."
        return {"success": True, "category": "exoplanets", "api": "NASA", "answer": answer, "data": data}

    # Magnetic field
    if any(k in text for k in ["magnetic field", "geomagnetic", "magnetic strength", "magnetic declination", "magnetic inclination"]):
        loc = await geocode_place(city)
        data = await earth_magnetic(loc["latitude"], loc["longitude"], 0.0)
        answer = (
            f"At {loc['name']}, the WMM2025 model estimates total magnetic intensity at "
            f"{data['total_intensity_nT']:.0f} nanotesla, declination {data['declination_deg']:.2f} degrees, "
            f"and inclination {data['inclination_deg']:.2f} degrees."
        )
        return {"success": True, "category": "magnetic_field", "api": "WMM2025", "answer": answer, "data": data}

    # Air / AQI
    if any(k in text for k in ["aqi", "air quality", "pollution", "pm2.5", "pm 2.5"]):
        data = await earth_air(city, 1)
        cur = data.get("air_quality", {}).get("current", {})
        answer = f"The current US AQI for {city} is {cur.get('us_aqi', 'unavailable')}, with PM2.5 at {cur.get('pm2_5', 'unavailable')} micrograms per cubic metre."
        return {"success": True, "category": "air_quality", "api": "Open-Meteo", "answer": answer, "data": data}

    # Weather / India city conditions
    if any(k in text for k in ["weather", "temperature", "forecast", "rain", "humidity", "wind"]):
        data = await earth_weather(city, 3)
        cur = data.get("weather", {}).get("current", {})
        answer = f"In {city}, the current temperature is {cur.get('temperature_2m', 'unavailable')} degrees Celsius, humidity is {cur.get('relative_humidity_2m', 'unavailable')} percent, and wind speed is {cur.get('wind_speed_10m', 'unavailable')} kilometres per hour."
        return {"success": True, "category": "weather", "api": "Open-Meteo", "answer": answer, "data": data}

    # Earthquake / disaster
    if any(k in text for k in ["earthquake", "earthquakes", "quake", "seismic"]):
        data = await earth_earthquakes(3.0, 7, True)
        features = data.get("features", []) if isinstance(data, dict) else []
        answer = f"USGS lists {len(features)} earthquakes of magnitude 3 or greater inside the approximate India bounding box during the last seven days."
        return {"success": True, "category": "earthquakes", "api": "USGS", "answer": answer, "data": data}

    # Life / habitability
    if any(k in text for k in ["life chance", "life probability", "habitable place", "habitability", "where can life"]):
        data = await earth_habitability(city)
        answer = f"For {city}, the present-condition habitability heuristic is {data['score']} out of 100. This is not a probability that life exists; it is only a rough environmental screening score."
        return {"success": True, "category": "habitability", "api": "Open-Meteo", "answer": answer, "data": data}

    # India combined fallback
    if "india" in text or "indian" in text:
        data = await india_snapshot(city)
        answer = f"I can provide India's live science snapshot for {city}, including weather, air quality, recent earthquakes, and the local WMM2025 magnetic field estimate."
        return {"success": True, "category": "india", "api": "Open-Meteo + USGS + WMM2025", "answer": answer, "data": data}

    return {
        "success": False,
        "category": "unknown",
        "api": "Router",
        "answer": "I can answer space, solar weather, asteroids, exoplanets, Earth weather, air quality, earthquakes, magnetic field, habitability screening, and India science questions.",
    }


# ==========================================
# 🇮🇳 ISRO / NRSC — BHOONIDHI + VEDAS
# ==========================================
# Credentials and API keys are read ONLY from environment variables.
# Nothing here is hard-coded so Render/.env can hold the secrets.
BHOONIDHI_API_BASE = os.getenv(
    "BHOONIDHI_API_BASE",
    "https://bhoonidhi-api.nrsc.gov.in"
).rstrip("/")
BHOONIDHI_USER_ID = os.getenv("BHOONIDHI_USER_ID", "").strip()
BHOONIDHI_PASSWORD = os.getenv("BHOONIDHI_PASSWORD", "")
BHOONIDHI_TOKEN = os.getenv("BHOONIDHI_ACCESS_TOKEN", "").strip()
BHOONIDHI_REFRESH_TOKEN = os.getenv("BHOONIDHI_REFRESH_TOKEN", "").strip()

VEDAS_API_KEY = os.getenv("VEDAS_API_KEY", "").strip()
VEDAS_WMS_URL = os.getenv(
    "VEDAS_WMS_URL",
    "https://vedas.sac.gov.in/vapi/ridam_server3/wms/"
).strip()

_bhoonidhi_access_token = BHOONIDHI_TOKEN or None
_bhoonidhi_refresh_token = BHOONIDHI_REFRESH_TOKEN or None
_bhoonidhi_token_expires_at = 0.0
_bhoonidhi_auth_lock = asyncio.Lock()


async def _bhoonidhi_token(force_refresh: bool=False):
    """Get/reuse a Bhoonidhi JWT. Never login for every request."""
    global _bhoonidhi_access_token, _bhoonidhi_refresh_token, _bhoonidhi_token_expires_at

    import time

    async with _bhoonidhi_auth_lock:
        if (
            not force_refresh
            and _bhoonidhi_access_token
            and time.time() < (_bhoonidhi_token_expires_at - 60)
        ):
            return _bhoonidhi_access_token

        if not BHOONIDHI_USER_ID or not BHOONIDHI_PASSWORD:
            raise HTTPException(
                status_code=503,
                detail="Bhoonidhi credentials are not configured in environment variables."
            )

        payload = {
            "userId": BHOONIDHI_USER_ID,
            "password": BHOONIDHI_PASSWORD,
            "grant_type": "refresh_token" if _bhoonidhi_refresh_token else "password",
        }
        if _bhoonidhi_refresh_token:
            payload["refresh_token"] = _bhoonidhi_refresh_token

        async with httpx.AsyncClient(follow_redirects=True, timeout=25.0) as client:
            response = await client.post(
                f"{BHOONIDHI_API_BASE}/auth/token",
                json=payload,
            )

        if response.status_code != 200 and _bhoonidhi_refresh_token:
            # Refresh token may have expired; fall back to username/password login.
            payload = {
                "userId": BHOONIDHI_USER_ID,
                "password": BHOONIDHI_PASSWORD,
                "grant_type": "password",
            }
            async with httpx.AsyncClient(follow_redirects=True, timeout=25.0) as client:
                response = await client.post(
                    f"{BHOONIDHI_API_BASE}/auth/token",
                    json=payload,
                )

        if response.status_code != 200:
            detail = response.text[:1000]
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Bhoonidhi authentication failed: {detail}"
            )

        data = response.json()
        _bhoonidhi_access_token = str(data.get("access_token") or "").strip()
        _bhoonidhi_refresh_token = str(data.get("refresh_token") or _bhoonidhi_refresh_token or "").strip()

        expires_in = int(data.get("expires_in") or 1200)
        _bhoonidhi_token_expires_at = time.time() + max(60, expires_in)

        if not _bhoonidhi_access_token:
            raise HTTPException(status_code=502, detail="Bhoonidhi returned no access token.")

        return _bhoonidhi_access_token


async def bhoonidhi_request(
    method: str,
    path: str,
    *,
    params=None,
    json_body=None,
    timeout: float=30.0,
):
    """Authenticated Bhoonidhi request with one automatic 401 re-login."""
    token = await _bhoonidhi_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }

    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
        response = await client.request(
            method,
            f"{BHOONIDHI_API_BASE}{path}",
            params=params,
            json=json_body,
            headers=headers,
        )

        if response.status_code == 401:
            token = await _bhoonidhi_token(force_refresh=True)
            headers["Authorization"] = f"Bearer {token}"
            response = await client.request(
                method,
                f"{BHOONIDHI_API_BASE}{path}",
                params=params,
                json=json_body,
                headers=headers,
            )

    if response.status_code >= 400:
        try:
            detail = response.json()
        except Exception:
            detail = response.text[:1500]
        raise HTTPException(status_code=response.status_code, detail=detail)

    content_type = response.headers.get("content-type", "")
    if "application/json" in content_type:
        return response.json()
    return response.content


@app.get("/api/science/isro/status")
async def isro_status():
    return {
        "success": True,
        "api": "ISRO",
        "bhoonidhi": {
            "configured": bool(BHOONIDHI_USER_ID and BHOONIDHI_PASSWORD),
            "base_url": BHOONIDHI_API_BASE,
            "token_cached": bool(_bhoonidhi_access_token),
        },
        "vedas": {
            "configured": bool(VEDAS_API_KEY),
            "wms_url": VEDAS_WMS_URL,
        },
    }


@app.get("/api/science/isro/bhoonidhi/collections")
async def bhoonidhi_collections():
    data = await bhoonidhi_request("GET", "/data/collections")
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/collection/{collection_id}")
async def bhoonidhi_collection(collection_id: str):
    if not collection_id.strip():
        raise HTTPException(status_code=400, detail="collection_id is required")
    data = await bhoonidhi_request(
        "GET", f"/data/collections/{urllib.parse.quote(collection_id.strip(), safe='')}"
    )
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/items/{collection_id}")
async def bhoonidhi_items(collection_id: str, limit: int=10):
    limit = max(1, min(limit, 100))
    data = await bhoonidhi_request(
        "GET",
        f"/data/collections/{urllib.parse.quote(collection_id.strip(), safe='')}/items",
        params={"limit": limit},
    )
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/item/{collection_id}/{item_id}")
async def bhoonidhi_item(collection_id: str, item_id: str):
    if not collection_id.strip() or not item_id.strip():
        raise HTTPException(status_code=400, detail="collection_id and item_id are required")
    data = await bhoonidhi_request(
        "GET",
        f"/data/collections/{urllib.parse.quote(collection_id.strip(), safe='')}/items/{urllib.parse.quote(item_id.strip(), safe='')}",
    )
    return {"success": True, "api": "Bhoonidhi", "data": data}


@app.get("/api/science/isro/bhoonidhi/search")
async def bhoonidhi_search(
    collection: str | None=None,
    bbox: str | None=None,
    datetime_range: str | None=None,
    limit: int=10,
):
    """STAC search wrapper for ISRO/NRSC Earth-observation products."""
    limit = max(1, min(limit, 100))
    params = {"limit": limit}

    if collection:
        params["collections"] = collection
    if datetime_range:
        params["datetime"] = datetime_range
    if bbox:
        params["bbox"] = bbox

    data = await bhoonidhi_request(
        "GET", "/data/search", params=params, timeout=40.0
    )
    return {
        "success": True,
        "api": "Bhoonidhi",
        "category": "isro_earth_observation",
        "data": data,
    }


@app.get("/api/science/isro/bhoonidhi/download")
async def bhoonidhi_download(item_id: str, collection: str):
    """Download an online Bhoonidhi product through the authenticated API."""
    if not item_id.strip() or not collection.strip():
        raise HTTPException(status_code=400, detail="item_id and collection are required")
    content = await bhoonidhi_request(
        "GET",
        "/download",
        params={"id": item_id.strip(), "collection": collection.strip()},
        timeout=120.0,
    )
    if isinstance(content, dict):
        return {"success": True, "api": "Bhoonidhi", "data": content}
    return Response(
        content=content,
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{item_id.strip()}.dat"'},
    )


@app.get("/api/science/isro/vedas/wms-url")
async def vedas_wms_url(
    bbox: str,
    service_name: str="sentinel2_NDVI_RGB",
    dataset_id: str="T3S1P1",
    from_time: str="",
    to_time: str="",
):
    """Build a VEDAS WMS URL without exposing the VEDAS key to the ESP32."""
    if not VEDAS_API_KEY:
        raise HTTPException(status_code=503, detail="VEDAS_API_KEY is not configured")
    if not bbox.strip():
        raise HTTPException(status_code=400, detail="bbox is required")

    # VEDAS publishes WMS samples through ridam_server3.  Keep the full key
    # server-side; callers receive a backend URL instead of the raw credential.
    args = [
        f"r_merge_method:max",
        f"g_merge_method:max",
        f"b_merge_method:max",
        f"r_dataset_id:{dataset_id}",
        f"g_dataset_id:{dataset_id}",
        f"b_dataset_id:{dataset_id}",
    ]
    if from_time:
        args.extend([f"r_from_time:{from_time}", f"g_from_time:{from_time}", f"b_from_time:{from_time}"])
    if to_time:
        args.extend([f"r_to_time:{to_time}", f"g_to_time:{to_time}", f"b_to_time:{to_time}"])

    params = {
        "SERVICE": "WMS",
        "VERSION": "1.3.0",
        "REQUEST": "GetMap",
        "FORMAT": "image/png",
        "TRANSPARENT": "true",
        "name": service_name,
        "layers": "T0S0M1",
        "PROJECTION": "EPSG:4326",
        "ARGS": ";".join(args),
        "STYLES": "",
        "WIDTH": "512",
        "HEIGHT": "512",
        "CRS": "EPSG:4326",
        "BBOX": bbox,
        "X-API-KEY": VEDAS_API_KEY,
    }
    proxy_params = {
        "bbox": bbox,
        "service_name": service_name,
        "dataset_id": dataset_id,
    }
    if from_time:
        proxy_params["from_time"] = from_time
    if to_time:
        proxy_params["to_time"] = to_time

    return {
        "success": True,
        "api": "VEDAS",
        "category": "earth_observation",
        "service": service_name,
        "proxy_path": "/api/science/isro/vedas/wms?" + urllib.parse.urlencode(proxy_params),
        "note": "VEDAS authentication stays server-side; the raw VEDAS API key is never returned to the ESP32/client.",
    }


@app.get("/api/science/isro/vedas/wms")
async def vedas_wms(
    bbox: str,
    service_name: str="sentinel2_NDVI_RGB",
    dataset_id: str="T3S1P1",
    from_time: str="",
    to_time: str="",
):
    """Proxy a VEDAS WMS image so the API key never reaches the ESP32."""
    if not VEDAS_API_KEY:
        raise HTTPException(status_code=503, detail="VEDAS_API_KEY is not configured")
    if not bbox.strip():
        raise HTTPException(status_code=400, detail="bbox is required")

    args = [
        "r_merge_method:max",
        "g_merge_method:max",
        "b_merge_method:max",
        f"r_dataset_id:{dataset_id}",
        f"g_dataset_id:{dataset_id}",
        f"b_dataset_id:{dataset_id}",
    ]
    if from_time:
        args.extend([f"r_from_time:{from_time}", f"g_from_time:{from_time}", f"b_from_time:{from_time}"])
    if to_time:
        args.extend([f"r_to_time:{to_time}", f"g_to_time:{to_time}", f"b_to_time:{to_time}"])

    params = {
        "SERVICE": "WMS",
        "VERSION": "1.3.0",
        "REQUEST": "GetMap",
        "FORMAT": "image/png",
        "TRANSPARENT": "true",
        "name": service_name,
        "layers": "T0S0M1",
        "PROJECTION": "EPSG:4326",
        "ARGS": ";".join(args),
        "STYLES": "",
        "WIDTH": "512",
        "HEIGHT": "512",
        "CRS": "EPSG:4326",
        "BBOX": bbox,
        "X-API-KEY": VEDAS_API_KEY,
    }
    headers = {
        "Referer": "https://vedas.sac.gov.in",
        "Origin": "https://vedas.sac.gov.in",
        "Accept": "image/png,image/*;q=0.8,*/*;q=0.5",
        "User-Agent": "SuperAlexa/1.0",
    }
    async with httpx.AsyncClient(follow_redirects=True, timeout=60.0) as client:
        response = await client.get(VEDAS_WMS_URL, params=params, headers=headers)
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text[:1000])
    return Response(
        content=response.content,
        media_type=response.headers.get("content-type", "image/png"),
        headers={"X-API-Source": "VEDAS"},
    )


# ==========================================
# 🌍 SCIENCE ROUTER — ISRO SOURCE SELECTION
# ==========================================
async def science_query_with_isro(q: str, city: str="Barasat"):
    """Route ISRO/EO requests before the legacy science router."""
    text = (q or "").strip().lower()

    isro_terms = [
        "isro", "bhoonidhi", "vedas", "nisar", "earth observation",
        "satellite image", "satellite imagery", "remote sensing",
        "ndvi", "vegetation index", "sentinel satellite", "cartosat",
        "oceansat", "resourcesat", "eos-04", "eos 04", "indian satellite",
    ]
    if not any(term in text for term in isro_terms):
        return None

    # VEDAS is best suited to image/vegetation/NDVI-style geospatial requests.
    if any(term in text for term in ["vedas", "ndvi", "vegetation", "satellite image", "satellite imagery"]):
        try:
            loc = await geocode_place(city)
            delta = 0.25
            bbox = f"{loc['longitude']-delta},{loc['latitude']-delta},{loc['longitude']+delta},{loc['latitude']+delta}"
            data = await vedas_wms_url(
                bbox=bbox,
                service_name="sentinel2_NDVI_RGB",
                dataset_id="T3S1P1",
            )
            return {
                "success": True,
                "api": "VEDAS",
                "category": "earth_observation",
                "answer": f"VEDAS Earth-observation imagery is available for {city}. I can use its Sentinel-2 NDVI imagery service for this area.",
                "data": data,
            }
        except Exception as exc:
            logger.warning(f"[VEDAS] Query failed: {exc}")
            # Continue to Bhoonidhi as a fallback.

    collection = None
    if "nisar" in text:
        collection = "NISAR_SSAR_RSLC"
    elif "sentinel" in text:
        collection = "Sentinel-1A_SAR-IW_GRD"

    try:
        data = await bhoonidhi_search(collection=collection, limit=5)
        return {
            "success": True,
            "api": "Bhoonidhi",
            "category": "isro_earth_observation",
            "answer": "Bhoonidhi has returned ISRO/NRSC Earth-observation satellite products matching the request.",
            "data": data,
        }
    except Exception as exc:
        logger.warning(f"[BHOONIDHI] Query failed: {exc}")
        return {
            "success": False,
            "api": "Bhoonidhi",
            "category": "isro_earth_observation",
            "answer": f"I could not access Bhoonidhi right now: {exc}",
            "data": {},
        }


# ==========================================
# 🎵 MUSIC STREAMING API (WITH ULTIMATE BOT BYPASS)
# ==========================================
@app.get("/play_music")
async def play_music(song: str="random"):
    """
    Render acts as the public music API.
    Actual YouTube extraction is done on the Azure VM,
    where yt-dlp + Deno + cookies are configured.
    """

    try:
        # Preserve the existing ESP32/API contract:
        # /play_music?song=...
        azure_url = f"{AZURE_MUSIC_SERVER_URL}/play_music"

        logger.info(f"[MUSIC] Forwarding to Azure: {song}")

        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=70.0
        ) as client:

            response = await client.get(
                azure_url,
                params={"song": song}
            )

        # Azure returned an HTTP error
        if response.status_code != 200:
            try:
                detail = response.json()
            except Exception:
                detail = response.text

            logger.error(
                f"[MUSIC] Azure returned {response.status_code}: {detail}"
            )

            raise HTTPException(
                status_code=response.status_code,
                detail=detail
            )

        data = response.json()

        if not data.get("success"):
            raise HTTPException(
                status_code=503,
                detail=data
            )

        # Return the same shape the ESP32 can consume.
        return {
            "success": True,
            "audio_url": data.get("audio_url"),
            "title": data.get("title", "Unknown"),
            "video_id": data.get("video_id"),
            "mime_type": data.get("mime_type", "audio/mp4"),
            "extension": data.get("extension", "m4a")
        }

    except HTTPException:
        raise

    except Exception as e:
        logger.exception(f"[MUSIC] Azure proxy error: {e}")
        raise HTTPException(
            status_code=503,
            detail=f"Azure music server unavailable: {str(e)}"
        )


# ==========================================
# 🌐 WEB REMOTE ENDPOINTS
# ==========================================
@app.get("/api/check_remote_command")
async def check_remote_command():
    """
    ESP32 polls this endpoint.
    Play commands intentionally contain both video_id and song/title so the
    firmware can use the human song title for the Azure yt-dlp search while
    retaining the YouTube video ID for queue tracking.
    """
    global current_remote_song, remote_queue, remote_queue_index
    global remote_playing_video_id, device_mode, pending_mode_announcement

    if pending_mode_announcement:
        announcement = pending_mode_announcement
        pending_mode_announcement = None
        return {
            "command": "mode_changed",
            "mode": device_mode,
            "mode_changed": True,
            "tts_text": announcement,
        }

    if current_remote_song:
        command = current_remote_song
        current_remote_song = None

        if command.startswith("__CMD__:"):
            return {
                "command": command.split(":", 1)[1],
                "mode": device_mode,
                "queue_remaining": max(
                    0, len(remote_queue) - max(remote_queue_index, 0) - 1
                ),
            }

        remote_playing_video_id = command
        return {
            "command": "play",
            "video_id": command,
            "song": command,
            "title": command,
            "artist": "Unknown",
            "thumbnail": "",
            "mode": device_mode,
            "queue_remaining": max(
                0, len(remote_queue) - max(remote_queue_index, 0) - 1
            ),
        }

    if (
        remote_queue
        and remote_queue_index < len(remote_queue) - 1
        and not remote_playing_video_id
        and device_mode == "song"
    ):
        remote_queue_index += 1
        song = remote_queue[remote_queue_index]
        remote_playing_video_id = str(song.get("video_id") or "").strip()

        return {
            "command": "play",
            "video_id": remote_playing_video_id,
            "song": song.get("title", "Unknown"),
            "title": song.get("title", "Unknown"),
            "artist": song.get("artist", "Unknown"),
            "thumbnail": song.get("thumbnail", ""),
            "mode": device_mode,
            "queue_index": remote_queue_index,
            "queue_length": len(remote_queue),
            "queue_remaining": len(remote_queue) - remote_queue_index - 1,
        }

    return {
        "command": "none",
        "mode": device_mode,
        "queue_index": remote_queue_index,
        "queue_length": len(remote_queue),
        "queue_remaining": max(
            0, len(remote_queue) - remote_queue_index - 1
        ),
    }


@app.post("/api/remote_play")
async def remote_play(request: Request):
    """
    Backward-compatible single-song play.
    """
    global remote_queue, remote_queue_index, remote_playing_video_id
    data = await request.json()
    video_id = str(data.get("video_id", "")).strip()

    if not video_id:
        raise HTTPException(status_code=400, detail="Missing video_id")
    if device_mode != "song":
        raise HTTPException(status_code=409, detail="Remote music requires Song Mode")

    remote_queue = [{
        "video_id": video_id,
        "title": data.get("title", "Unknown"),
        "artist": data.get("artist", "Unknown"),
        "thumbnail": data.get("thumbnail", ""),
    }]
    remote_queue_index = -1
    remote_playing_video_id = None

    return {
        "success": True,
        "message": "Song queued",
        "queue_length": 1,
        "mode": device_mode,
    }


@app.post("/api/remote_queue")
async def remote_queue_api(request: Request):
    """
    Queue a complete list of songs for ESP32 sequential playback.
    The browser sends the whole visible/search queue when a song is selected.
    """
    global remote_queue, remote_queue_index, remote_playing_video_id

    data = await request.json()
    songs = data.get("songs", [])

    if device_mode != "song":
        raise HTTPException(status_code=409, detail="Remote music requires Song Mode")
    if not isinstance(songs, list) or not songs:
        raise HTTPException(status_code=400, detail="songs must be a non-empty list")

    cleaned = []
    seen = set()

    for item in songs:
        if not isinstance(item, dict):
            continue

        video_id = str(item.get("video_id", "")).strip()
        if not video_id or video_id in seen:
            continue

        seen.add(video_id)
        cleaned.append({
            "video_id": video_id,
            "title": str(item.get("title", "Unknown")),
            "artist": str(item.get("artist", "Unknown")),
            "thumbnail": str(item.get("thumbnail", "")),
        })

    if not cleaned:
        raise HTTPException(status_code=400, detail="No valid songs supplied")

    start_index = int(data.get("start_index", 0))
    start_index = max(0, min(start_index, len(cleaned) - 1))

    remote_queue = cleaned
    remote_queue_index = start_index - 1
    remote_playing_video_id = None

    return {
        "success": True,
        "message": "Queue loaded",
        "queue_length": len(remote_queue),
        "start_index": start_index,
        "mode": device_mode,
    }


@app.post("/api/remote_control")
async def remote_control(request: Request):
    global current_remote_song, remote_playing_video_id
    data = await request.json()
    command = str(data.get("command", "")).lower().strip()
    video_id = data.get("video_id")

    if command == "play" and video_id:
        if device_mode != "song":
            raise HTTPException(status_code=409, detail="Remote music requires Song Mode")
        # Single-song/backward-compatible command.
        current_remote_song = str(video_id)
        remote_playing_video_id = None
        return {"success": True, "message": "Play queued", "mode": device_mode}

    if command in ("toggle", "pause", "resume", "stop", "next", "previous"):
        current_remote_song = "__CMD__:" + command

        if command == "stop":
            remote_playing_video_id = None

        return {
            "success": True,
            "message": f"{command} queued",
            "mode": device_mode,
        }

    raise HTTPException(status_code=400, detail="Invalid remote command")


@app.post("/api/remote_playback_finished")
async def remote_playback_finished(request: Request):
    """
    ESP32 calls this when the current audio really finishes.
    Empty request bodies are accepted for backward compatibility. If another
    queue item exists, the next play command is returned immediately.
    """
    global remote_playing_video_id, remote_queue, remote_queue_index

    try:
        data = await request.json()
    except Exception:
        data = {}

    finished_video_id = str(data.get("video_id", "") or "").strip()

    if (
        remote_playing_video_id
        and finished_video_id
        and finished_video_id != remote_playing_video_id
    ):
        return {
            "command": "none",
            "success": True,
            "ignored": True,
            "reason": "stale_video_id",
            "next_available": False,
            "mode": device_mode,
        }

    remote_playing_video_id = None

    has_next = (
        bool(remote_queue)
        and remote_queue_index < len(remote_queue) - 1
        and device_mode == "song"
    )

    if has_next:
        remote_queue_index += 1
        song = remote_queue[remote_queue_index]
        remote_playing_video_id = str(song.get("video_id") or "").strip()

        return {
            "command": "play",
            "success": True,
            "video_id": remote_playing_video_id,
            "song": song.get("title", "Unknown"),
            "title": song.get("title", "Unknown"),
            "artist": song.get("artist", "Unknown"),
            "thumbnail": song.get("thumbnail", ""),
            "mode": device_mode,
            "queue_index": remote_queue_index,
            "queue_length": len(remote_queue),
            "queue_remaining": len(remote_queue) - remote_queue_index - 1,
            "next_available": True,
        }

    return {
        "command": "none",
        "success": True,
        "next_available": False,
        "next_index": None,
        "queue_remaining": 0,
        "mode": device_mode,
    }


@app.get("/api/device_mode")
async def get_device_mode():
    return {
        "success": True,
        "mode": device_mode,
        "label": "Song Mode" if device_mode == "song" else "Alexa Mode",
        "default_city": DEFAULT_CITY,
        "default_pin": DEFAULT_PIN,
        "music_remote_only": True,
        "remote_queue": True,
    }


@app.post("/api/device_mode")
async def set_device_mode(request: Request):
    global device_mode, pending_mode_announcement
    data = await request.json()
    mode = str(data.get("mode", "")).lower().strip()

    if mode not in ("alexa", "song"):
        raise HTTPException(status_code=400, detail="mode must be 'alexa' or 'song'")

    previous_mode = device_mode
    device_mode = mode
    if previous_mode != mode:
        pending_mode_announcement = (
            "Song mode enabled. Music is controlled from the remote."
            if mode == "song"
            else "Alexa mode enabled. Voice assistant mode is active."
        )

    # Switching back to Alexa mode should stop queued remote playback.
    if mode == "alexa":
        global current_remote_song, remote_playing_video_id
        current_remote_song = "__CMD__:stop"
        remote_playing_video_id = None

    return {
        "success": True,
        "mode": device_mode,
        "label": "Song Mode" if device_mode == "song" else "Alexa Mode",
        "mode_changed": previous_mode != mode,
        "tts_text": pending_mode_announcement,
    }


@app.get("/api/search_remote")
async def search_remote(q: str):
    if not youtube_api: raise HTTPException(status_code=500, detail="YouTube API not configured.")
    try:
        request = youtube_api.search().list(part="snippet", maxResults=20, q=q, type="video")
        response = request.execute()
        formatted_songs = []
        for item in response.get("items", []):
            try:
                import html
                formatted_songs.append({
                    "video_id": item["id"]["videoId"],
                    "title": html.unescape(item["snippet"]["title"]),
                    "artist": item["snippet"]["channelTitle"],
                    "thumbnail": item["snippet"]["thumbnails"].get("medium", {}).get("url", "")
                })
            except: continue
        return {"success": True, "songs": formatted_songs}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/home_data")
async def get_home_data():
    if not ytmusic: return {"success": True, "sections": []}
    try:
        home_sections = ytmusic.get_home(limit=6)
        formatted_sections = []
        for section in home_sections:
            if not isinstance(section, dict): continue
            formatted_songs = []
            for item in section.get('contents', []):
                if not isinstance(item, dict) or not item.get('videoId'): continue
                formatted_songs.append({
                    "video_id": item.get('videoId'),
                    "title": item.get('title', 'Unknown'),
                    "artist": item.get('artists', [{'name':'Unknown'}])[0].get('name', 'Unknown'),
                    "thumbnail": item.get('thumbnails', [{'url':''}])[-1].get('url', '')
                })
            if formatted_songs:
                formatted_sections.append({"section_title": section.get('title', 'Recommended'), "songs": formatted_songs})
        return {"success": True, "sections": formatted_sections}
    except:
        return {"success": True, "sections": []}


@app.get("/remote", response_class=HTMLResponse)
async def serve_remote():
    html_content = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
    <meta name="theme-color" content="#030303">
    <title>Music</title>

    <link href="https://fonts.googleapis.com/css2?family=Roboto:wght@400;500;700&display=swap" rel="stylesheet">
    <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Material+Symbols+Outlined:opsz,wght,FILL,GRAD@24,400,0,0">
    <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Material+Symbols+Rounded:opsz,wght,FILL,GRAD@24,400,1,0">

    <style>
        :root {
            --bg: #030303;
            --surface: #212121;
            --surface-2: #272727;
            --hover: rgba(255,255,255,.10);
            --hover-2: rgba(255,255,255,.14);
            --text: #fff;
            --muted: #aaa;
            --line: #333;
            --red: #ff0000;
            --player: #212121;
            --sidebar: 240px;
            --player-height: 76px;
        }

        * {
            box-sizing: border-box;
            margin: 0;
            padding: 0;
        }

        html, body {
            width: 100%;
            height: 100%;
            background: var(--bg);
            color: var(--text);
            font-family: Roboto, Arial, sans-serif;
        }

        body {
            overflow: hidden;
        }

        button, input {
            font: inherit;
        }

        button {
            border: 0;
        }

        .app {
            width: 100%;
            height: 100vh;
            display: flex;
        }

        /* ---------- SIDEBAR ---------- */

        .sidebar {
            width: var(--sidebar);
            min-width: var(--sidebar);
            height: calc(100vh - var(--player-height));
            background: var(--bg);
            padding: 12px;
            overflow-y: auto;
            scrollbar-width: thin;
            scrollbar-color: #444 transparent;
            z-index: 20;
        }

        .menu-btn {
            height: 56px;
            display: flex;
            align-items: center;
            gap: 16px;
            padding: 0 16px;
            margin-bottom: 10px;
            cursor: pointer;
            border-radius: 8px;
        }

        .menu-btn:hover {
            background: var(--hover);
        }

        .logo {
            display: flex;
            align-items: center;
            gap: 4px;
            font-size: 22px;
            font-weight: 700;
            letter-spacing: -1px;
        }

        .logo .material-symbols-rounded {
            color: var(--red);
            font-size: 30px;
        }

        .nav-item {
            height: 48px;
            display: flex;
            align-items: center;
            gap: 18px;
            padding: 0 16px;
            border-radius: 8px;
            cursor: pointer;
            color: #fff;
            opacity: .82;
            font-size: 15px;
            font-weight: 500;
            transition: background .18s, opacity .18s;
        }

        .nav-item:hover,
        .nav-item.active {
            background: var(--surface);
            opacity: 1;
        }

        .divider {
            height: 1px;
            background: var(--line);
            margin: 16px 0;
        }

        .new-playlist {
            width: fit-content;
            height: 38px;
            padding: 0 16px;
            margin: 0 0 14px 12px;
            display: flex;
            align-items: center;
            gap: 9px;
            border-radius: 20px;
            background: var(--hover);
            color: #fff;
            cursor: pointer;
            font-size: 14px;
            font-weight: 500;
            transition: background .18s, transform .1s;
        }

        .new-playlist:hover {
            background: var(--hover-2);
        }

        .new-playlist:active {
            transform: scale(.98);
        }

        .playlist-item {
            padding: 9px 16px;
            border-radius: 8px;
            cursor: pointer;
        }

        .playlist-item:hover {
            background: var(--hover);
        }

        .pl-title {
            font-size: 14px;
            margin-bottom: 3px;
        }

        .pl-subtitle {
            display: flex;
            align-items: center;
            gap: 4px;
            color: var(--muted);
            font-size: 12px;
        }

        /* ---------- MAIN ---------- */

        .main {
            flex: 1;
            min-width: 0;
            height: calc(100vh - var(--player-height));
            position: relative;
        }

        .topbar {
            position: absolute;
            top: 0;
            left: 0;
            right: 0;
            height: 72px;
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 24px;
            padding: 0 32px;
            background: rgba(3,3,3,.90);
            backdrop-filter: blur(14px);
            -webkit-backdrop-filter: blur(14px);
            z-index: 15;
        }

        .search-box {
            width: min(520px, 60vw);
            height: 42px;
            display: flex;
            align-items: center;
            gap: 12px;
            padding: 0 16px;
            background: var(--surface);
            border: 1px solid #333;
            border-radius: 7px;
            color: var(--muted);
            transition: border-color .18s, background .18s;
        }

        .search-box:focus-within {
            border-color: #555;
            background: #262626;
        }

        .search-box input {
            width: 100%;
            height: 100%;
            border: 0;
            outline: 0;
            background: transparent;
            color: #fff;
            font-size: 15px;
        }

        .search-box input::placeholder {
            color: #aaa;
        }

        .top-icons {
            display: flex;
            align-items: center;
            gap: 18px;
        }

        .icon-button {
            width: 40px;
            height: 40px;
            display: grid;
            place-items: center;
            border-radius: 50%;
            cursor: pointer;
            color: #fff;
        }

        .icon-button:hover {
            background: var(--hover);
        }

        .mode-switch {
            min-height: 40px;
            padding: 0 14px;
            display: inline-flex;
            align-items: center;
            justify-content: center;
            gap: 8px;
            border: 1px solid #3d3d3d;
            border-radius: 20px;
            background: #212121;
            color: #fff;
            cursor: pointer;
            font-size: 13px;
            font-weight: 500;
            transition: background .18s, border-color .18s, transform .1s;
        }

        .mode-switch:hover {
            background: #303030;
            border-color: #555;
        }

        .mode-switch:active {
            transform: scale(.98);
        }

        .mode-switch.song {
            border-color: #666;
        }

        .profile {
            width: 34px;
            height: 34px;
            display: grid;
            place-items: center;
            border-radius: 50%;
            background: #5e35b1;
            font-weight: 700;
        }

        .content {
            width: 100%;
            height: 100%;
            overflow-y: auto;
            padding: 88px 32px 48px;
            scrollbar-width: thin;
            scrollbar-color: #444 transparent;
        }

        .content::-webkit-scrollbar {
            width: 10px;
        }

        .content::-webkit-scrollbar-thumb {
            background: #444;
            border-radius: 6px;
        }

        /* ---------- CHIPS ---------- */

        .chips-wrap {
            position: relative;
            margin-bottom: 38px;
        }

        .chips {
            display: flex;
            gap: 12px;
            overflow-x: auto;
            padding: 2px 0 8px;
            scroll-behavior: smooth;
            scrollbar-width: none;
            cursor: grab;
            user-select: none;
            touch-action: pan-x;
        }

        .chips::-webkit-scrollbar {
            display: none;
        }

        .chip {
            flex: 0 0 auto;
            height: 40px;
            padding: 0 17px;
            border: 1px solid #333;
            border-radius: 8px;
            display: flex;
            align-items: center;
            background: var(--surface);
            color: #fff;
            cursor: pointer;
            white-space: nowrap;
            font-size: 14px;
            font-weight: 500;
            transition: background .18s, transform .1s;
        }

        .chip:hover {
            background: #333;
        }

        .chip:active {
            transform: scale(.98);
        }

        /* ---------- SECTIONS ---------- */

        .section {
            margin-bottom: 42px;
        }

        .section-header {
            height: 38px;
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-bottom: 16px;
        }

        .section-title {
            font-size: 26px;
            line-height: 1;
            font-weight: 700;
            letter-spacing: -.5px;
        }

        .section-actions {
            display: flex;
            gap: 6px;
        }

        .round-btn {
            width: 36px;
            height: 36px;
            display: grid;
            place-items: center;
            border-radius: 50%;
            background: transparent;
            color: #fff;
            cursor: pointer;
        }

        .round-btn:hover {
            background: var(--hover);
        }

        /* Quick picks: dense YouTube Music-like grid */

        .quick-grid {
            display: grid;
            grid-template-columns: repeat(2, minmax(300px, 1fr));
            column-gap: 28px;
            row-gap: 2px;
        }

        .quick-item {
            min-width: 0;
            height: 68px;
            display: flex;
            align-items: center;
            gap: 14px;
            padding: 8px;
            border-radius: 6px;
            cursor: pointer;
        }

        .quick-item:hover {
            background: var(--hover);
        }

        .quick-item img {
            width: 52px;
            height: 52px;
            border-radius: 4px;
            object-fit: cover;
            flex: 0 0 auto;
        }

        .song-info {
            min-width: 0;
            flex: 1;
        }

        .song-title {
            font-size: 15px;
            font-weight: 500;
            line-height: 1.3;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        .song-subtitle {
            color: var(--muted);
            font-size: 13px;
            margin-top: 4px;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        .item-more {
            width: 34px;
            height: 34px;
            display: grid;
            place-items: center;
            color: #aaa;
            border-radius: 50%;
            opacity: 0;
        }

        .quick-item:hover .item-more,
        .list-item:hover .item-more {
            opacity: 1;
        }

        .item-more:hover {
            background: var(--hover);
            color: #fff;
        }

        /* Horizontal shelves */

        .shelf-wrap {
            position: relative;
        }

        .shelf {
            display: flex;
            gap: 20px;
            overflow-x: auto;
            padding: 2px 0 16px;
            scroll-behavior: smooth;
            scroll-snap-type: x proximity;
            scrollbar-width: thin;
            scrollbar-color: #4a4a4a transparent;
            cursor: grab;
            user-select: none;
            touch-action: pan-x;
        }

        .shelf::-webkit-scrollbar {
            height: 7px;
        }

        .shelf::-webkit-scrollbar-track {
            background: transparent;
        }

        .shelf::-webkit-scrollbar-thumb {
            background: #4a4a4a;
            border-radius: 8px;
        }

        .shelf:active,
        .chips:active {
            cursor: grabbing;
        }

        .shelf-card {
            width: 190px;
            min-width: 190px;
            scroll-snap-align: start;
            cursor: pointer;
        }

        .thumb {
            position: relative;
            width: 190px;
            height: 107px;
            border-radius: 8px;
            overflow: hidden;
            background: #181818;
            margin-bottom: 10px;
        }

        .thumb img {
            width: 100%;
            height: 100%;
            object-fit: cover;
            display: block;
            transition: transform .20s, opacity .20s;
        }

        .shelf-card:hover .thumb img {
            transform: scale(1.03);
            opacity: .72;
        }

        .thumb-play {
            position: absolute;
            left: 50%;
            top: 50%;
            width: 48px;
            height: 48px;
            transform: translate(-50%, -50%) scale(.9);
            display: grid;
            place-items: center;
            border-radius: 50%;
            background: #fff;
            color: #111;
            opacity: 0;
            transition: opacity .18s, transform .18s;
        }

        .shelf-card:hover .thumb-play {
            opacity: 1;
            transform: translate(-50%, -50%) scale(1);
        }

        .shelf-title {
            font-size: 15px;
            line-height: 1.3;
            font-weight: 500;
            display: -webkit-box;
            -webkit-line-clamp: 2;
            -webkit-box-orient: vertical;
            overflow: hidden;
        }

        .shelf-subtitle {
            margin-top: 4px;
            color: var(--muted);
            font-size: 13px;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        .shelf-arrow {
            position: absolute;
            z-index: 4;
            top: 50%;
            transform: translateY(-60%);
            width: 42px;
            height: 42px;
            display: grid;
            place-items: center;
            border-radius: 50%;
            background: rgba(33,33,33,.96);
            color: #fff;
            cursor: pointer;
            box-shadow: 0 2px 10px rgba(0,0,0,.45);
            opacity: 0;
            transition: opacity .15s;
        }

        .shelf-wrap:hover .shelf-arrow {
            opacity: 1;
        }

        .shelf-arrow.left {
            left: -16px;
        }

        .shelf-arrow.right {
            right: -16px;
        }

        /* Search result list */

        .search-grid {
            display: grid;
            grid-template-columns: repeat(2, minmax(300px, 1fr));
            gap: 2px 24px;
        }

        .list-item {
            min-width: 0;
            min-height: 68px;
            display: flex;
            align-items: center;
            gap: 14px;
            padding: 8px;
            border-radius: 6px;
            cursor: pointer;
        }

        .list-item:hover {
            background: var(--hover);
        }

        .list-item img {
            width: 52px;
            height: 52px;
            object-fit: cover;
            border-radius: 4px;
            flex: 0 0 auto;
        }

        .list-item-info {
            min-width: 0;
            flex: 1;
        }

        #loading-msg {
            margin: 70px 0;
            text-align: center;
            color: var(--muted);
            font-size: 15px;
        }

        /* ---------- PLAYER ---------- */

        .player {
            position: fixed;
            left: 0;
            right: 0;
            bottom: 0;
            height: var(--player-height);
            display: grid;
            grid-template-columns: minmax(250px, 1fr) minmax(330px, 1.25fr) minmax(250px, 1fr);
            align-items: center;
            gap: 18px;
            padding: 0 16px;
            background: rgba(33,33,33,.98);
            border-top: 1px solid #333;
            z-index: 100;
        }

        .progress {
            position: absolute;
            left: 0;
            right: 0;
            top: -1px;
            height: 3px;
            background: #3d3d3d;
            cursor: pointer;
        }

        .progress-fill {
            height: 100%;
            width: 0%;
            background: var(--red);
        }

        .player-left,
        .player-middle,
        .player-right {
            min-width: 0;
            display: flex;
            align-items: center;
        }

        .player-left {
            gap: 15px;
        }

        .player-art {
            width: 48px;
            height: 48px;
            border-radius: 4px;
            object-fit: cover;
            display: none;
            flex: 0 0 auto;
        }

        .player-meta {
            min-width: 0;
        }

        .player-title {
            font-size: 14px;
            font-weight: 500;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        .player-artist {
            color: var(--muted);
            font-size: 13px;
            margin-top: 4px;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }

        .player-middle {
            justify-content: center;
            gap: 18px;
        }

        .control {
            width: 40px;
            height: 40px;
            display: grid;
            place-items: center;
            border-radius: 50%;
            background: transparent;
            color: #fff;
            cursor: pointer;
        }

        .control:hover {
            background: var(--hover);
        }

        .control.play {
            width: 46px;
            height: 46px;
            font-size: 34px;
        }

        .time {
            min-width: 74px;
            color: #aaa;
            font-size: 12px;
            text-align: center;
        }

        .player-right {
            justify-content: flex-end;
            gap: 7px;
        }

        .toggle.active {
            color: #fff;
        }

        .toggle.active .material-symbols-outlined {
            color: #fff;
        }

        .volume {
            display: flex;
            align-items: center;
            gap: 7px;
            margin-left: 4px;
        }

        .volume-range {
            width: 82px;
            accent-color: #fff;
            cursor: pointer;
        }

        /* ---------- MODAL / TOAST ---------- */

        .modal-backdrop {
            position: fixed;
            inset: 0;
            display: none;
            align-items: center;
            justify-content: center;
            background: rgba(0,0,0,.72);
            z-index: 300;
            padding: 20px;
        }

        .modal-backdrop.open {
            display: flex;
        }

        .modal {
            width: min(430px, 100%);
            background: #282828;
            border-radius: 12px;
            box-shadow: 0 12px 45px rgba(0,0,0,.55);
            padding: 22px;
        }

        .modal h2 {
            font-size: 20px;
            margin-bottom: 18px;
        }

        .modal input {
            width: 100%;
            height: 44px;
            padding: 0 14px;
            border-radius: 5px;
            border: 1px solid #555;
            outline: none;
            background: #181818;
            color: #fff;
        }

        .modal-actions {
            display: flex;
            justify-content: flex-end;
            gap: 8px;
            margin-top: 20px;
        }

        .modal-btn {
            min-width: 82px;
            height: 38px;
            padding: 0 16px;
            border-radius: 20px;
            cursor: pointer;
            color: #fff;
            background: transparent;
        }

        .modal-btn:hover {
            background: var(--hover);
        }

        .modal-btn.primary {
            background: #fff;
            color: #111;
        }

        #toast {
            position: fixed;
            left: 50%;
            bottom: calc(var(--player-height) + 24px);
            transform: translateX(-50%) translateY(12px);
            background: #333;
            color: #fff;
            padding: 11px 16px;
            border-radius: 6px;
            font-size: 14px;
            opacity: 0;
            pointer-events: none;
            transition: opacity .18s, transform .18s;
            z-index: 400;
        }

        #toast.show {
            opacity: 1;
            transform: translateX(-50%) translateY(0);
        }

        /* ---------- RESPONSIVE ---------- */

        @media (max-width: 1050px) {
            .sidebar {
                width: 78px;
                min-width: 78px;
                padding: 8px;
            }

            .nav-item {
                justify-content: center;
                padding: 0;
                font-size: 0;
            }

            .menu-btn {
                justify-content: center;
                padding: 0;
            }

            .logo span:last-child,
            .new-playlist,
            .playlist-item,
            .divider {
                display: none;
            }

            .player {
                grid-template-columns: 1fr 1fr 1fr;
            }

            .player-left {
                min-width: 0;
            }

            .player-art {
                display: none !important;
            }

            .volume-range {
                display: none;
            }
        }

        @media (max-width: 760px) {
            :root {
                --player-height: 82px;
            }

            .sidebar {
                display: none;
            }

            .main {
                height: calc(100vh - var(--player-height));
            }

            .topbar {
                height: 62px;
                padding: 0 12px;
            }

            .search-box {
                width: 100%;
            }

            .top-icons {
                display: flex;
                gap: 6px;
            }

            .top-icons .icon-button,
            .top-icons .profile {
                display: none;
            }

            .mode-switch {
                display: inline-flex;
                padding: 0 11px;
            }

            .content {
                padding: 74px 14px 35px;
            }

            .quick-grid,
            .search-grid {
                grid-template-columns: 1fr;
            }

            .section-title {
                font-size: 22px;
            }

            .shelf-card,
            .thumb {
                width: 165px;
                min-width: 165px;
            }

            .thumb {
                height: 93px;
            }

            .shelf {
                gap: 14px;
            }

            .shelf-arrow {
                display: none;
            }

            .player {
                grid-template-columns: 1fr auto;
                gap: 8px;
                padding: 0 10px;
            }

            .player-middle {
                justify-content: flex-end;
                gap: 2px;
            }

            .player-middle .time {
                display: none;
            }

            .player-right {
                display: none;
            }

            .player-left {
                gap: 9px;
            }

            .player-title {
                font-size: 13px;
            }

            .player-artist {
                font-size: 12px;
            }

            .player-left .player-art {
                display: block !important;
                width: 44px;
                height: 44px;
            }

            .control {
                width: 38px;
                height: 38px;
            }

            .control.play {
                width: 42px;
                height: 42px;
            }
        }
    </style>
</head>

<body>
<div class="app">

    <aside class="sidebar">
        <div class="menu-btn" id="menu-btn">
            <span class="material-symbols-outlined">menu</span>
            <div class="logo">
                <span class="material-symbols-rounded">play_circle</span>
                <span>Music</span>
            </div>
        </div>

        <div class="nav-item active" data-nav="home" onclick="loadHomeData()">
            <span class="material-symbols-rounded">home</span>
            <span>Home</span>
        </div>

        <div class="nav-item" data-nav="explore" onclick="toast('Explore is ready for search')">
            <span class="material-symbols-outlined">explore</span>
            <span>Explore</span>
        </div>

        <div class="nav-item" data-nav="library" onclick="showLibrary()">
            <span class="material-symbols-outlined">library_music</span>
            <span>Library</span>
        </div>

        <div class="divider"></div>

        <div class="new-playlist" onclick="openPlaylistModal()">
            <span class="material-symbols-outlined" style="font-size:19px">add</span>
            <span>New playlist</span>
        </div>

        <div id="playlist-sidebar"></div>

        <div class="playlist-item" onclick="showLiked()">
            <div class="pl-title">Liked Music</div>
            <div class="pl-subtitle">
                <span class="material-symbols-rounded" style="font-size:16px">push_pin</span>
                Auto playlist
            </div>
        </div>

        <div class="playlist-item">
            <div class="pl-title">Episodes for Later</div>
            <div class="pl-subtitle">Auto playlist</div>
        </div>
    </aside>

    <main class="main">

        <header class="topbar">
            <div class="search-box">
                <span class="material-symbols-outlined">search</span>
                <input
                    id="search-input"
                    autocomplete="off"
                    type="text"
                    placeholder="Search songs, albums, artists, podcasts"
                >
            </div>

            <div class="top-icons">
                <button class="mode-switch" id="mode-switch" title="Switch ESP32 mode">
                    <span class="material-symbols-rounded" id="mode-icon">record_voice_over</span>
                    <span id="mode-label">Alexa Mode</span>
                </button>

                <div class="icon-button" title="Cast">
                    <span class="material-symbols-outlined">cast</span>
                </div>
                <div class="profile">R</div>
            </div>
        </header>

        <section class="content" id="content">

            <div class="chips-wrap">
                <div class="chips drag-scroll">
                    <div class="chip">Podcasts</div>
                    <div class="chip">Workout</div>
                    <div class="chip">Feel good</div>
                    <div class="chip">Romance</div>
                    <div class="chip">Party</div>
                    <div class="chip">Energize</div>
                    <div class="chip">Relax</div>
                    <div class="chip">Commute</div>
                    <div class="chip">Sad</div>
                </div>
            </div>

            <div id="loading-msg">Fetching your personal music data...</div>
            <div id="dynamic-content"></div>

        </section>
    </main>
</div>

<!-- PLAYER -->
<div class="player">

    <div class="progress" id="progress-bar" title="Playback progress">
        <div class="progress-fill" id="progress-fill"></div>
    </div>

    <div class="player-left">
        <img id="player-img" class="player-art" src="" alt="">
        <div class="player-meta">
            <div class="player-title" id="player-title">Not Playing</div>
            <div class="player-artist" id="player-artist">Send a song to Alexa</div>
        </div>

        <button class="control" id="like-btn" title="Like">
            <span class="material-symbols-outlined">thumb_up</span>
        </button>
        <button class="control" id="dislike-btn" title="Dislike">
            <span class="material-symbols-outlined">thumb_down</span>
        </button>
        <button class="control" id="more-btn" title="More">
            <span class="material-symbols-outlined">more_vert</span>
        </button>
    </div>

    <div class="player-middle">
        <button class="control" id="prev-btn" title="Previous">
            <span class="material-symbols-rounded">skip_previous</span>
        </button>

        <button class="control play" id="main-play-btn" title="Play/Pause">
            <span class="material-symbols-rounded">play_arrow</span>
        </button>

        <button class="control" id="next-btn" title="Next">
            <span class="material-symbols-rounded">skip_next</span>
        </button>

        <div class="time" id="time-text">0:00</div>
    </div>

    <div class="player-right">

        <button class="control" id="repeat-btn" title="Repeat">
            <span class="material-symbols-outlined">repeat</span>
        </button>

        <button class="control" id="shuffle-btn" title="Shuffle">
            <span class="material-symbols-outlined">shuffle</span>
        </button>

        <div class="volume">
            <button class="control" id="volume-btn" title="Volume">
                <span class="material-symbols-outlined" id="volume-icon">volume_up</span>
            </button>
            <input
                id="volume-range"
                class="volume-range"
                type="range"
                min="0"
                max="100"
                value="80"
            >
        </div>

        <button class="control" id="fullscreen-btn" title="Full screen">
            <span class="material-symbols-outlined">open_in_full</span>
        </button>
    </div>
</div>

<!-- PLAYLIST MODAL -->
<div class="modal-backdrop" id="playlist-modal">
    <div class="modal">
        <h2>Create new playlist</h2>
        <input id="playlist-name" maxlength="40" placeholder="Playlist name">
        <div class="modal-actions">
            <button class="modal-btn" onclick="closePlaylistModal()">Cancel</button>
            <button class="modal-btn primary" onclick="createPlaylist()">Create</button>
        </div>
    </div>
</div>

<div id="toast"></div>

<script>
    /* =========================================================
       State
       ========================================================= */

    let currentVideoId = null;
    let currentTitle = "";
    let currentArtist = "";
    let currentThumb = "";

    let isRemotePlaying = false;
    let isRepeat = false;
    let isShuffle = false;
    let isMuted = false;

    let playQueue = [];
    let queueIndex = -1;

    let progressTimer = null;
    let progressValue = 0;

    let deviceMode = "alexa";

    const $ = id => document.getElementById(id);

    async function loadDeviceMode() {
        try {
            const response = await fetch("/api/device_mode");
            if (!response.ok) return;

            const data = await response.json();
            deviceMode = data.mode || "alexa";
            updateModeButton();
        } catch (e) {
            console.warn("Mode read failed", e);
        }
    }

    function updateModeButton() {
        const btn = $("mode-switch");
        const label = $("mode-label");
        const icon = $("mode-icon");

        if (!btn || !label || !icon) return;

        const songMode = deviceMode === "song";

        btn.classList.toggle("song", songMode);
        label.innerText = songMode ? "Song Mode" : "Alexa Mode";
        icon.innerText = songMode ? "music_note" : "record_voice_over";
        btn.title = songMode
            ? "Switch ESP32 to Alexa Mode"
            : "Switch ESP32 to Song Mode";
    }

    async function switchDeviceMode() {
        const next = deviceMode === "song" ? "alexa" : "song";

        try {
            const response = await fetch("/api/device_mode", {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify({mode: next})
            });

            if (!response.ok) throw new Error("Mode switch failed");

            const data = await response.json();
            deviceMode = data.mode || next;
            updateModeButton();
            toast(deviceMode === "song"
                ? "ESP32: Song Mode"
                : "ESP32: Alexa Mode");
        } catch (e) {
            toast("Could not switch ESP32 mode");
        }
    }

    /* =========================================================
       Helpers
       ========================================================= */

    function escapeHtml(value) {
        return String(value ?? "")
            .replaceAll("&", "&amp;")
            .replaceAll("<", "&lt;")
            .replaceAll(">", "&gt;")
            .replaceAll('"', "&quot;")
            .replaceAll("'", "&#039;");
    }

    function escapeAttr(value) {
        return String(value ?? "")
            .replaceAll("\\\\", "\\\\\\\\")
            .replaceAll("'", "\\\\'");
    }

    function toast(message) {
        const el = $("toast");
        el.innerText = message;
        el.classList.add("show");
        clearTimeout(window.__toastTimer);
        window.__toastTimer = setTimeout(
            () => el.classList.remove("show"),
            2200
        );
    }

    function formatTime(seconds) {
        seconds = Math.max(0, Math.floor(seconds || 0));
        const m = Math.floor(seconds / 60);
        const s = String(seconds % 60).padStart(2, "0");
        return `${m}:${s}`;
    }

    function updatePlayButton() {
        $("main-play-btn").innerHTML = `
            <span class="material-symbols-rounded">
                ${isRemotePlaying ? "pause" : "play_arrow"}
            </span>
        `;
    }

    function updateProgress(value) {
        progressValue = Math.max(0, Math.min(100, value));
        $("progress-fill").style.width = progressValue + "%";
        $("time-text").innerText =
            progressValue > 0
                ? formatTime(progressValue * 2.67)
                : "0:00";
    }

    function startVisualProgress() {
        clearInterval(progressTimer);
        progressValue = 0;
        updateProgress(0);

        progressTimer = setInterval(() => {
            if (!isRemotePlaying) return;

            progressValue += 0.18;

            if (progressValue >= 100) {
                if (isRepeat && currentVideoId) {
                    progressValue = 0;
                    queueRemoteCommand("play", currentVideoId)
                        .catch(() => {});
                } else {
                    clearInterval(progressTimer);
                    isRemotePlaying = false;
                    updatePlayButton();
                }
            }

            updateProgress(progressValue);
        }, 1000);
    }

    /* =========================================================
       Remote control
       ========================================================= */

    async function queueRemoteCommand(command, videoId = null) {
        const response = await fetch("/api/remote_control", {
            method: "POST",
            headers: {
                "Content-Type": "application/json"
            },
            body: JSON.stringify({
                command,
                video_id: videoId
            })
        });

        if (!response.ok) {
            throw new Error("Remote command failed");
        }

        return response.json();
    }

    async function queueRemoteSongs(queue, startIndex) {
        const response = await fetch("/api/remote_queue", {
            method: "POST",
            headers: {
                "Content-Type": "application/json"
            },
            body: JSON.stringify({
                songs: queue,
                start_index: startIndex
            })
        });

        if (!response.ok) {
            throw new Error("Queue upload failed");
        }

        return response.json();
    }

    async function playSong(
        videoId,
        title,
        artist,
        thumbUrl,
        sourceQueue = null
    ) {
        currentVideoId = videoId;
        currentTitle = title;
        currentArtist = artist;
        currentThumb = thumbUrl || "";

        if (Array.isArray(sourceQueue) && sourceQueue.length) {
            playQueue = sourceQueue;

            queueIndex = playQueue.findIndex(
                s => s.video_id === videoId
            );

            if (queueIndex < 0) queueIndex = 0;
        }

        isRemotePlaying = true;
        updatePlayButton();

        if (currentThumb) {
            $("player-img").src = currentThumb;
            $("player-img").style.display = "block";
        }

        $("player-title").innerText = currentTitle;
        $("player-artist").innerHTML =
            `${escapeHtml(currentArtist || "Unknown")} ` +
            `&nbsp;•&nbsp; ` +
            `<span style="color:#ff0000">Connecting to Alexa...</span>`;

        try {
            if (Array.isArray(sourceQueue) && sourceQueue.length) {
                await queueRemoteSongs(sourceQueue, queueIndex);
            } else {
                await queueRemoteCommand("play", videoId);
            }

            $("player-artist").innerHTML =
                `${escapeHtml(currentArtist || "Unknown")} ` +
                `&nbsp;•&nbsp; ` +
                `<span style="color:#fff">Playing on ESP32 Speaker</span>`;

            startVisualProgress();

        } catch (error) {
            isRemotePlaying = false;
            updatePlayButton();

            $("player-artist").innerHTML =
                `${escapeHtml(currentArtist || "Unknown")} ` +
                `&nbsp;•&nbsp; ` +
                `<span style="color:#f55">Network Error</span>`;

            toast("Could not reach ESP32");
        }
    }

    async function playRelative(direction) {
        if (!playQueue.length) {
            toast("Choose a song first");
            return;
        }

        if (isShuffle && playQueue.length > 1) {
            let next;
            do {
                next = Math.floor(
                    Math.random() * playQueue.length
                );
            } while (next === queueIndex);

            queueIndex = next;

        } else {

            queueIndex += direction;

            if (isRepeat) {
                queueIndex =
                    (queueIndex + playQueue.length)
                    % playQueue.length;
            } else if (
                queueIndex < 0 ||
                queueIndex >= playQueue.length
            ) {
                queueIndex = Math.max(
                    0,
                    Math.min(
                        playQueue.length - 1,
                        queueIndex
                    )
                );

                toast(
                    direction > 0
                        ? "End of queue"
                        : "Start of queue"
                );

                return;
            }
        }

        const song = playQueue[queueIndex];

        if (song) {
            await playSong(
                song.video_id,
                song.title,
                song.artist,
                song.thumbnail,
                playQueue
            );
        }
    }

    /* =========================================================
       Home rendering
       ========================================================= */

    function renderSongObject(song, queue) {
        const q = encodeURIComponent(
            JSON.stringify(queue)
        );

        return `
            <div
                class="quick-item"
                onclick='playSong(
                    ${JSON.stringify(song.video_id)},
                    ${JSON.stringify(song.title || "Unknown")},
                    ${JSON.stringify(song.artist || "Unknown")},
                    ${JSON.stringify(song.thumbnail || "")},
                    ${q ? "JSON.parse(decodeURIComponent(" + JSON.stringify(q) + "))" : "null"}
                )'
            >
                <img
                    src="${escapeHtml(song.thumbnail || "")}"
                    loading="lazy"
                    alt=""
                >

                <div class="song-info">
                    <div class="song-title">
                        ${escapeHtml(song.title || "Unknown")}
                    </div>

                    <div class="song-subtitle">
                        ${escapeHtml(song.artist || "Unknown")}
                    </div>
                </div>

                <button
                    class="item-more"
                    onclick="event.stopPropagation(); toast('More options coming soon')"
                    title="More"
                >
                    <span class="material-symbols-outlined">more_vert</span>
                </button>
            </div>
        `;
    }

    function renderShelfSong(song, queue) {
        const q = encodeURIComponent(
            JSON.stringify(queue)
        );

        return `
            <div
                class="shelf-card"
                onclick='playSong(
                    ${JSON.stringify(song.video_id)},
                    ${JSON.stringify(song.title || "Unknown")},
                    ${JSON.stringify(song.artist || "Unknown")},
                    ${JSON.stringify(song.thumbnail || "")},
                    JSON.parse(decodeURIComponent(${JSON.stringify(q)}))
                )'
            >
                <div class="thumb">
                    <img
                        src="${escapeHtml(song.thumbnail || "")}"
                        loading="lazy"
                        alt=""
                    >
                    <div class="thumb-play">
                        <span class="material-symbols-rounded">
                            play_arrow
                        </span>
                    </div>
                </div>

                <div class="shelf-title">
                    ${escapeHtml(song.title || "Unknown")}
                </div>

                <div class="shelf-subtitle">
                    ${escapeHtml(song.artist || "Unknown")}
                </div>
            </div>
        `;
    }

    function renderSection(section, index) {
        const songs = Array.isArray(section.songs)
            ? section.songs
            : [];

        if (!songs.length) return "";

        const queue = songs.map(s => ({
            video_id: s.video_id,
            title: s.title,
            artist: s.artist,
            thumbnail: s.thumbnail
        }));

        const isQuick =
            index === 0 ||
            String(section.section_title || "")
                .toLowerCase()
                .includes("quick picks");

        const title =
            escapeHtml(
                section.section_title || "Recommended"
            );

        if (isQuick) {
            return `
                <section class="section">
                    <div class="section-header">
                        <div class="section-title">${title}</div>
                    </div>

                    <div class="quick-grid">
                        ${songs.map(
                            s => renderSongObject(s, queue)
                        ).join("")}
                    </div>
                </section>
            `;
        }

        const shelfId =
            "shelf-" +
            Math.random()
                .toString(36)
                .slice(2);

        return `
            <section class="section">
                <div class="section-header">
                    <div class="section-title">${title}</div>

                    <div class="section-actions">
                        <button
                            class="round-btn"
                            onclick="scrollShelf('${shelfId}', -1)"
                            title="Scroll left"
                        >
                            <span class="material-symbols-outlined">
                                chevron_left
                            </span>
                        </button>

                        <button
                            class="round-btn"
                            onclick="scrollShelf('${shelfId}', 1)"
                            title="Scroll right"
                        >
                            <span class="material-symbols-outlined">
                                chevron_right
                            </span>
                        </button>
                    </div>
                </div>

                <div class="shelf-wrap">
                    <div
                        class="shelf drag-scroll"
                        id="${shelfId}"
                    >
                        ${songs.map(
                            s => renderShelfSong(s, queue)
                        ).join("")}
                    </div>

                    <button
                        class="shelf-arrow left"
                        onclick="scrollShelf('${shelfId}', -1)"
                    >
                        <span class="material-symbols-outlined">
                            chevron_left
                        </span>
                    </button>

                    <button
                        class="shelf-arrow right"
                        onclick="scrollShelf('${shelfId}', 1)"
                    >
                        <span class="material-symbols-outlined">
                            chevron_right
                        </span>
                    </button>
                </div>
            </section>
        `;
    }

    async function loadHomeData() {
        $("search-input").value = "";
        $("loading-msg").style.display = "block";
        $("loading-msg").innerText =
            "Fetching your personal music data...";
        $("dynamic-content").innerHTML = "";

        setActiveNav("home");

        try {
            const response =
                await fetch("/api/home_data");

            const data = await response.json();

            $("loading-msg").style.display = "none";

            if (
                data.success &&
                Array.isArray(data.sections) &&
                data.sections.length
            ) {
                $("dynamic-content").innerHTML =
                    data.sections
                        .map(renderSection)
                        .join("");

                initDragScroll();
                return;
            }

            $("dynamic-content").innerHTML =
                `<div style="color:#aaa">
                    No personal music data found.
                </div>`;

        } catch (error) {
            $("loading-msg").innerText =
                "Failed to load music data.";
        }
    }

    /* =========================================================
       Search
       ========================================================= */

    $("search-input").addEventListener(
        "keydown",
        async function(e) {

            if (e.key !== "Enter") return;

            const query = this.value.trim();

            if (!query) {
                loadHomeData();
                return;
            }

            $("loading-msg").style.display = "block";
            $("loading-msg").innerText =
                `Searching for "${query}"...`;

            $("dynamic-content").innerHTML = "";

            try {

                const response =
                    await fetch(
                        "/api/search_remote?q=" +
                        encodeURIComponent(query)
                    );

                const data = await response.json();

                $("loading-msg").style.display = "none";

                if (
                    data.success &&
                    Array.isArray(data.songs) &&
                    data.songs.length
                ) {

                    const queue =
                        data.songs.map(s => ({
                            video_id: s.video_id,
                            title: s.title,
                            artist: s.artist,
                            thumbnail: s.thumbnail
                        }));

                    const html = `
                        <section class="section">
                            <div class="section-header">
                                <div class="section-title">
                                    Search results
                                </div>
                            </div>

                            <div class="search-grid">
                                ${
                                    data.songs.map(
                                        s => `
                                            <div
                                                class="list-item"
                                                onclick='playSong(
                                                    ${JSON.stringify(s.video_id)},
                                                    ${JSON.stringify(s.title)},
                                                    ${JSON.stringify(s.artist)},
                                                    ${JSON.stringify(s.thumbnail || "")},
                                                    ${JSON.stringify(queue)}
                                                )'
                                            >
                                                <img
                                                    src="${escapeHtml(s.thumbnail || "")}"
                                                    loading="lazy"
                                                    alt=""
                                                >

                                                <div class="list-item-info">
                                                    <div class="song-title">
                                                        ${escapeHtml(s.title)}
                                                    </div>
                                                    <div class="song-subtitle">
                                                        ${escapeHtml(s.artist)}
                                                    </div>
                                                </div>

                                                <button
                                                    class="item-more"
                                                    onclick="event.stopPropagation(); toast('More options coming soon')"
                                                >
                                                    <span class="material-symbols-outlined">
                                                        more_vert
                                                    </span>
                                                </button>
                                            </div>
                                        `
                                    ).join("")
                                }
                            </div>
                        </section>
                    `;

                    $("dynamic-content").innerHTML = html;

                } else {

                    $("dynamic-content").innerHTML =
                        `<div style="
                            color:#aaa;
                            text-align:center;
                            margin-top:50px;
                        ">
                            No songs found.
                        </div>`;
                }

            } catch (error) {

                $("loading-msg").innerText =
                    "Search failed.";
            }
        }
    );

    /* =========================================================
       Shelf scrolling
       ========================================================= */

    function scrollShelf(id, direction) {
        const shelf = $(id);
        if (!shelf) return;

        shelf.scrollBy({
            left: direction * 620,
            behavior: "smooth"
        });
    }

    /* =========================================================
       Drag / touch horizontal scrolling
       ========================================================= */

    function initDragScroll() {

        document.querySelectorAll(".drag-scroll")
            .forEach(el => {

                if (el.dataset.dragReady === "1") {
                    return;
                }

                el.dataset.dragReady = "1";

                let down = false;
                let startX = 0;
                let startScroll = 0;

                el.addEventListener(
                    "pointerdown",
                    e => {

                        down = true;
                        startX = e.clientX;
                        startScroll = el.scrollLeft;

                        el.setPointerCapture?.(
                            e.pointerId
                        );

                        el.style.cursor = "grabbing";
                    }
                );

                el.addEventListener(
                    "pointermove",
                    e => {

                        if (!down) return;

                        el.scrollLeft =
                            startScroll -
                            (e.clientX - startX);
                    }
                );

                const stop = () => {
                    down = false;
                    el.style.cursor = "grab";
                };

                el.addEventListener(
                    "pointerup",
                    stop
                );

                el.addEventListener(
                    "pointercancel",
                    stop
                );

                el.addEventListener(
                    "pointerleave",
                    stop
                );
            });
    }

    document.addEventListener(
        "wheel",
        e => {

            const shelf =
                e.target.closest(
                    ".shelf, .chips"
                );

            if (
                !shelf ||
                shelf.scrollWidth <= shelf.clientWidth
            ) {
                return;
            }

            if (
                Math.abs(e.deltaY) >
                Math.abs(e.deltaX)
            ) {

                e.preventDefault();

                shelf.scrollLeft += e.deltaY;
            }
        },
        { passive: false }
    );

    /* =========================================================
       Player buttons
       ========================================================= */

    $("main-play-btn").addEventListener(
        "click",
        async () => {

            if (!currentVideoId) {
                toast("Choose a song first");
                return;
            }

            try {

                await queueRemoteCommand("toggle");

                isRemotePlaying =
                    !isRemotePlaying;

                updatePlayButton();

            } catch (e) {

                toast("ESP32 command failed");
            }
        }
    );

    $("prev-btn").addEventListener(
        "click",
        () => playRelative(-1)
    );

    $("next-btn").addEventListener(
        "click",
        () => playRelative(1)
    );

    $("repeat-btn").addEventListener(
        "click",
        () => {

            isRepeat = !isRepeat;

            $("repeat-btn")
                .classList.toggle(
                    "active",
                    isRepeat
                );

            toast(
                isRepeat
                    ? "Repeat on"
                    : "Repeat off"
            );
        }
    );

    $("shuffle-btn").addEventListener(
        "click",
        () => {

            isShuffle = !isShuffle;

            $("shuffle-btn")
                .classList.toggle(
                    "active",
                    isShuffle
                );

            toast(
                isShuffle
                    ? "Shuffle on"
                    : "Shuffle off"
            );
        }
    );

    $("volume-range").addEventListener(
        "input",
        e => {

            const value =
                Number(e.target.value);

            $("volume-icon").innerText =
                value === 0
                    ? "volume_off"
                    : value < 50
                        ? "volume_down"
                        : "volume_up";

            /*
             * The current ESP32 API does not expose a volume
             * command, so this controls the remote UI state only.
             */
        }
    );

    $("volume-btn").addEventListener(
        "click",
        () => {

            isMuted = !isMuted;

            $("volume-icon").innerText =
                isMuted
                    ? "volume_off"
                    : "volume_up";

            $("volume-range").value =
                isMuted ? 0 : 80;
        }
    );

    $("progress-bar").addEventListener(
        "click",
        e => {

            if (!currentVideoId) return;

            const rect =
                $("progress-bar")
                    .getBoundingClientRect();

            const percent =
                ((e.clientX - rect.left) /
                rect.width) * 100;

            updateProgress(percent);
        }
    );

    $("like-btn").addEventListener(
        "click",
        () => toast("Liked")
    );

    $("dislike-btn").addEventListener(
        "click",
        () => toast("Not interested")
    );

    $("more-btn").addEventListener(
        "click",
        () => toast("More options")
    );

    $("fullscreen-btn").addEventListener(
        "click",
        async () => {

            try {

                if (!document.fullscreenElement) {
                    await document.documentElement
                        .requestFullscreen();
                } else {
                    await document.exitFullscreen();
                }

            } catch (e) {
                toast("Full screen unavailable");
            }
        }
    );

    /* =========================================================
       Playlist UI
       ========================================================= */

    function getPlaylists() {
        try {
            return JSON.parse(
                localStorage.getItem(
                    "alexa_playlists"
                ) || "[]"
            );
        } catch {
            return [];
        }
    }

    function savePlaylists(playlists) {
        localStorage.setItem(
            "alexa_playlists",
            JSON.stringify(playlists)
        );
    }

    function renderPlaylists() {

        const box =
            $("playlist-sidebar");

        if (!box) return;

        box.innerHTML =
            getPlaylists()
                .map(
                    p => `
                        <div
                            class="playlist-item"
                            onclick="openPlaylist('${escapeAttr(p.id)}')"
                        >
                            <div class="pl-title">
                                ${escapeHtml(p.name)}
                            </div>
                            <div class="pl-subtitle">
                                ${p.songs.length} songs
                            </div>
                        </div>
                    `
                )
                .join("");
    }

    function openPlaylistModal() {

        $("playlist-modal")
            .classList.add("open");

        $("playlist-name").value = "";

        setTimeout(
            () => $("playlist-name").focus(),
            50
        );
    }

    function closePlaylistModal() {
        $("playlist-modal")
            .classList.remove("open");
    }

    function createPlaylist() {

        const name =
            $("playlist-name")
                .value
                .trim();

        if (!name) {
            toast("Enter a playlist name");
            return;
        }

        const playlists =
            getPlaylists();

        playlists.push({
            id:
                Date.now().toString(36),
            name,
            songs: []
        });

        savePlaylists(playlists);
        renderPlaylists();
        closePlaylistModal();

        toast("Playlist created");
    }

    function openPlaylist(id) {

        const playlist =
            getPlaylists()
                .find(p => p.id === id);

        if (!playlist) return;

        setActiveNav("library");

        $("loading-msg").style.display =
            "none";

        if (!playlist.songs.length) {

            $("dynamic-content").innerHTML =
                `<div style="
                    color:#aaa;
                    margin-top:50px;
                    text-align:center;
                ">
                    "${escapeHtml(playlist.name)}"
                    is empty.
                </div>`;

            return;
        }

        const queue =
            playlist.songs;

        $("dynamic-content").innerHTML = `
            <section class="section">
                <div class="section-header">
                    <div class="section-title">
                        ${escapeHtml(playlist.name)}
                    </div>
                </div>

                <div class="search-grid">
                    ${queue.map(s => `
                        <div
                            class="list-item"
                            onclick='playSong(
                                ${JSON.stringify(s.video_id)},
                                ${JSON.stringify(s.title)},
                                ${JSON.stringify(s.artist)},
                                ${JSON.stringify(s.thumbnail || "")},
                                ${JSON.stringify(queue)}
                            )'
                        >
                            <img
                                src="${escapeHtml(s.thumbnail || "")}"
                                alt=""
                            >

                            <div class="list-item-info">
                                <div class="song-title">
                                    ${escapeHtml(s.title)}
                                </div>

                                <div class="song-subtitle">
                                    ${escapeHtml(s.artist)}
                                </div>
                            </div>
                        </div>
                    `).join("")}
                </div>
            </section>
        `;
    }

    function showLibrary() {
        setActiveNav("library");
        renderPlaylists();
        toast("Your playlists are on the left");
    }

    function showLiked() {
        toast("Liked Music is handled by your YTMusic account");
    }

    $("playlist-modal").addEventListener(
        "click",
        e => {
            if (e.target === $("playlist-modal")) {
                closePlaylistModal();
            }
        }
    );

    $("playlist-name").addEventListener(
        "keydown",
        e => {
            if (e.key === "Enter") {
                createPlaylist();
            }
        }
    );

    /* =========================================================
       Navigation
       ========================================================= */

    function setActiveNav(name) {

        document
            .querySelectorAll(".nav-item")
            .forEach(el => {

                el.classList.toggle(
                    "active",
                    el.dataset.nav === name
                );
            });
    }

    /* =========================================================
       Boot
       ========================================================= */

    renderPlaylists();
    initDragScroll();
    loadDeviceMode();
    loadHomeData();

    $("mode-switch").addEventListener(
        "click",
        switchDeviceMode
    );
</script>

</body>
</html>
    """
    return HTMLResponse(content=html_content)


# ==========================================
# 1. NORMAL TTS 
# ==========================================
@app.get("/tts")
async def generate_tts(text: str, user_msg: str="", background_tasks: BackgroundTasks=None):
    if user_msg and user_msg.strip(): asyncio.create_task(save_to_drive(user_msg, text))
    try:
        communicate = edge_tts.Communicate(text, "en-IN-NeerjaNeural")
        audio_bytes = bytearray()
        async for chunk in communicate.stream():
            if chunk["type"] == "audio": audio_bytes.extend(chunk["data"])
        return Response(content=bytes(audio_bytes), media_type="audio/mpeg", headers={"Content-Length": str(len(audio_bytes)), "Connection": "close"})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ==========================================
# 2. PREPARE TTS 
# ==========================================
@app.post("/prepare_tts")
async def prepare_tts(request: Request):
    try:
        data = await request.json()
        text = data.get("text", "")
        user_msg = data.get("user_msg", "")
        text_id = str(uuid.uuid4())[:8]
        communicate = edge_tts.Communicate(text, "en-IN-NeerjaNeural")
        audio_bytes = bytearray()
        async for chunk in communicate.stream():
            if chunk["type"] == "audio": audio_bytes.extend(chunk["data"])
        tts_cache[text_id] = bytes(audio_bytes)
        if user_msg and user_msg.strip(): asyncio.create_task(save_to_drive(user_msg, text))
        return {"id": text_id}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


# ==========================================
# 3. STREAM TTS 
# ==========================================
@app.get("/stream_tts")
async def stream_tts(id: str):
    if id not in tts_cache: raise HTTPException(status_code=404, detail="ID not found")
    return Response(content=tts_cache[id], media_type="audio/mpeg", headers={"Connection": "close"})


# ==========================================
# 4. BOOT TTS 
# ==========================================
@app.get("/boot_tts")
async def generate_boot_tts():
    boot_text = "Arc Reactor starting. ... ... ... Wi-Fi connected. ... ... ... Hardware initialized. ... ... ... Alexa online boss! How can I assist you today?"
    try:
        communicate = edge_tts.Communicate(boot_text, "en-IN-NeerjaNeural")
        audio_bytes = bytearray()
        async for chunk in communicate.stream():
            if chunk["type"] == "audio": audio_bytes.extend(chunk["data"])
        return Response(content=bytes(audio_bytes), media_type="audio/mpeg")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
