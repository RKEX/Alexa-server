import os
from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import Response, HTMLResponse, StreamingResponse
import edge_tts
import httpx
import urllib.parse
import logging
import asyncio
import uuid
import subprocess
import socket
import signal
from pathlib import Path
from ytmusicapi import YTMusic
import yt_dlp
from dotenv import load_dotenv
from googleapiclient.discovery import build

# Load environment variables from .env file 
load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

# ==========================================
# YOUTUBE PO-TOKEN PROVIDER
# ==========================================
# YouTube now uses Proof-of-Origin (PO) tokens for some playback clients.
# The provider is optional: if it is available locally (Render Docker setup),
# yt-dlp will use it automatically; otherwise existing fallbacks remain.
BGUTIL_PROVIDER_URL = os.getenv("BGUTIL_PROVIDER_URL", "http://127.0.0.1:4416")
BGUTIL_AUTO_START = os.getenv("BGUTIL_AUTO_START", "1").lower() in ("1", "true", "yes")
BGUTIL_SERVER_DIR = os.getenv("BGUTIL_SERVER_DIR", "/opt/bgutil/server")
bgutil_process = None


def _port_open(host: str, port: int, timeout: float=0.35) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _start_bgutil_provider():
    global bgutil_process
    if not BGUTIL_AUTO_START:
        logger.info("ℹ️ BgUtils auto-start disabled.")
        return
    parsed = urllib.parse.urlparse(BGUTIL_PROVIDER_URL)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 4416
    if _port_open(host, port):
        logger.info(f"✅ BgUtils PO-token provider already reachable: {BGUTIL_PROVIDER_URL}")
        return
    server_main = Path(BGUTIL_SERVER_DIR) / "build" / "main.js"
    node_bin = os.getenv("NODE_BIN", "node")
    if not server_main.is_file():
        logger.warning(f"⚠️ BgUtils provider not installed at {server_main}. Music fallbacks will be used.")
        return
    try:
        bgutil_process = subprocess.Popen(
            [node_bin, str(server_main), "--port", str(port)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        import time
        for _ in range(30):
            if _port_open(host, port):
                logger.info(f"✅ BgUtils PO-token provider started on {host}:{port}")
                return
            time.sleep(0.2)
        logger.warning("⚠️ BgUtils provider did not become ready within the startup window.")
    except Exception as exc:
        logger.warning(f"⚠️ Could not start BgUtils provider: {exc}")


def _stop_bgutil_provider():
    global bgutil_process
    if bgutil_process and bgutil_process.poll() is None:
        try:
            os.killpg(os.getpgid(bgutil_process.pid), signal.SIGTERM)
        except Exception:
            try:
                bgutil_process.terminate()
            except Exception:
                pass
    bgutil_process = None


@app.on_event("startup")
async def _startup_music_provider():
    await asyncio.to_thread(_start_bgutil_provider)


@app.on_event("shutdown")
async def _shutdown_music_provider():
    _stop_bgutil_provider()


@app.get("/music_status")
async def music_status():
    parsed = urllib.parse.urlparse(BGUTIL_PROVIDER_URL)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 4416
    return {
        "yt_dlp": getattr(yt_dlp.version, "__version__", "unknown"),
        "bgutil_provider_url": BGUTIL_PROVIDER_URL,
        "bgutil_reachable": _port_open(host, port),
        "bgutil_server_dir": BGUTIL_SERVER_DIR,
    }


APPS_SCRIPT_URL = os.getenv("APPS_SCRIPT_URL", "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec")
YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY")

# Initialize Official YouTube API Client
youtube_api = None
if YOUTUBE_API_KEY:
    try:
        youtube_api = build('youtube', 'v3', developerKey=YOUTUBE_API_KEY)
        logger.info("✅ Official YouTube Data API v3 Initialized.")
    except Exception as e:
        logger.error(f"❌ Failed to initialize YouTube API: {e}")
else:
    logger.warning("⚠️ YOUTUBE_API_KEY not found in .env file.")

# Log yt-dlp version on boot — outdated yt-dlp is the #1 cause of
# "Requested format is not available" errors, since YouTube changes
# what each client reports almost weekly.
try:
    logger.info(f"ℹ️ yt-dlp version: {yt_dlp.version.__version__}")
except Exception:
    pass

# 🚀 Keeps the fully generated audio ready
tts_cache = {}

# 🎵 Keeps track of the song currently requested from the web remote
current_remote_song = None
# Short-lived server-side cache for signed YouTube audio URLs.
music_stream_cache = {}

# ==========================================
# YOUTUBE MUSIC SETUP (Runs on boot - Used for Home Data & Playback)
# ==========================================
try:
    ytmusic = YTMusic("browser.json")
    logger.info("✅ YouTube Music Authenticated via browser.json.")
except Exception as e:
    logger.error(f"❌ YTMusic Auth Error: {e}")
    ytmusic = None


async def save_to_drive(user_msg: str, ai_msg: str):
    if not user_msg or not user_msg.strip():
        return
    system_msgs = ["System Booting", "System Status", "System Ready", "Alarm Triggered"]
    if user_msg in system_msgs:
        return
    try:
        encoded_user = urllib.parse.quote(user_msg, safe='')
        encoded_ai = urllib.parse.quote(ai_msg, safe='')
        url = f"{APPS_SCRIPT_URL}?action=save_chat&user_msg={encoded_user}&ai_msg={encoded_ai}"
        async with httpx.AsyncClient(follow_redirects=True, timeout=30.0) as client:
            await client.get(url)
            logger.info("✅ Chat saved to Drive.")
    except Exception as e:
        logger.error(f"❌ Drive save error: {str(e)}")


@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check(): return {"status": "ok"}

# ==========================================
# 🎵 MUSIC STREAMING API (CLOUD FAIL-SAFE, ANTI-BOT & COOKIES)
# ==========================================


# Ordered list of extraction strategies. Each is tried in turn until one
# succeeds, so a "Requested format is not available" from one client/format
# combo no longer kills the whole request — it just falls through to the
# next strategy.
_EXTRACTION_STRATEGIES = [
    {
        "name": "mweb + bgutil PO token",
        "use_cookies": False,
        "opts": {
            "format": "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio/best",
            "extractor_args": {
                "youtube": {"player_client": ["mweb"]},
                "youtubepot-bgutilhttp": {"base_url": BGUTIL_PROVIDER_URL},
            },
        },
    },
    {
        "name": "android_vr (no account cookies)",
        "use_cookies": False,
        "opts": {
            "format": "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio/best",
            "extractor_args": {"youtube": {"player_client": ["android_vr"]}},
        },
    },
    {
        "name": "tv (no account cookies)",
        "use_cookies": False,
        "opts": {
            "format": "bestaudio/best",
            "extractor_args": {"youtube": {"player_client": ["tv"]}},
        },
    },
    {
        "name": "web_safari (cookies)",
        "use_cookies": True,
        "opts": {
            "format": "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio/best",
            "extractor_args": {"youtube": {"player_client": ["web_safari"]}},
        },
    },
    {
        "name": "web_embedded (no cookies)",
        "use_cookies": False,
        "opts": {
            "format": "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio/best",
            "extractor_args": {"youtube": {"player_client": ["web_embedded"]}},
        },
    },
    {
        "name": "web (cookies)",
        "use_cookies": True,
        "opts": {
            "format": "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio/best",
            "extractor_args": {"youtube": {"player_client": ["web"]}},
        },
    },
]


def _extract_audio(video_id: str, fallback_title: str="Unknown"):
    """
    Extract a playable audio URL using several YouTube player clients.

    The important fix here is using yt-dlp's `player_client` extractor
    argument.  The previous code used `client`, which is not the current
    yt-dlp option and therefore did not reliably select the intended clients.
    """
    cookie_path = os.getenv("YOUTUBE_COOKIES_FILE", "cookies.txt")
    has_cookies = os.path.isfile(cookie_path)

    base_opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "nocheckcertificate": True,
        "http_headers": {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/151.0.0.0 Safari/537.36"
            ),
            "Accept-Language": "en-US,en;q=0.9",
        },
        "js_runtimes": {"node": None},
        "remote_components": ["ejs:github"],
    }

    last_error = None

    parsed_provider = urllib.parse.urlparse(BGUTIL_PROVIDER_URL)
    provider_host = parsed_provider.hostname or "127.0.0.1"
    provider_port = parsed_provider.port or 4416
    logger.info(
        f"🎵 Music extraction starting for {video_id}; "
        f"BgUtils={'READY' if _port_open(provider_host, provider_port) else 'UNAVAILABLE'}"
    )

    for strategy in _EXTRACTION_STRATEGIES:
        ydl_opts = {**base_opts, **strategy["opts"]}

        # Do NOT pass account cookies to clients that explicitly do not
        # support them. In particular, current yt-dlp docs note that
        # android/ios clients do not support account cookies, and some TV
        # clients can become DRM-only when cookies are supplied.
        if strategy.get("use_cookies") and has_cookies:
            ydl_opts["cookiefile"] = cookie_path

        try:
            logger.info(
                f"🎵 Trying YouTube extraction: {strategy['name']} "
                f"(cookies={'yes' if strategy.get('use_cookies') and has_cookies else 'no'})"
            )
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(
                    f"https://www.youtube.com/watch?v={video_id}", download=False
                )

                # yt-dlp can occasionally return None or a wrapper object
                # when a player client cannot resolve a playable stream.
                if not info:
                    raise RuntimeError(
                        f"yt-dlp returned no info for strategy: {strategy['name']}"
                    )

                # Handle an entry/playlist wrapper defensively.
                if isinstance(info, dict) and info.get("entries"):
                    entries = [entry for entry in info["entries"] if entry]
                    if entries:
                        info = entries[0]

                if not isinstance(info, dict):
                    raise RuntimeError(
                        f"Unexpected yt-dlp result type: {type(info).__name__}"
                    )

                audio_url = info.get("url")

                # If there is no top-level URL, select a playable audio format.
                if not audio_url:
                    formats = info.get("formats") or []
                    audio_formats = [
                        fmt for fmt in formats
                        if isinstance(fmt, dict)
                        and fmt.get("url")
                        and (
                            str(fmt.get("vcodec", "none")) == "none"
                            or str(fmt.get("acodec", "none")) != "none"
                        )
                    ]

                    if audio_formats:
                        preferred = sorted(
                            audio_formats,
                            key=lambda f: (
                                str(f.get("ext", "")) not in ("m4a", "mp4", "webm"),
                                -(f.get("abr") or 0),
                            ),
                        )
                        audio_url = preferred[0].get("url")

                if not audio_url:
                    raise RuntimeError(
                        f"No playable audio URL returned by strategy: {strategy['name']}"
                    )

                final_title = info.get("title") or fallback_title
                media_ext = str(info.get("ext") or "mp4").lower()
                logger.info(
                    f"✅ Extraction succeeded via: {strategy['name']} "
                    f"({media_ext})"
                )
                return audio_url, final_title, media_ext

        except Exception as e:
            last_error = e
            logger.warning(
                f"⚠️ Extraction strategy failed [{strategy['name']}]: {e}"
            )
            continue

    raise last_error if last_error else RuntimeError(
        "All YouTube extraction strategies failed"
    )


@app.get("/stream_music")
async def stream_music(id: str, request: Request):
    """Proxy a cached YouTube audio URL through the Render server to ESP32."""
    item = music_stream_cache.get(id)
    if not item:
        raise HTTPException(status_code=404, detail="Music stream ID not found or expired")

    audio_url = item["audio_url"]
    range_header = request.headers.get("range")
    upstream_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
        "Accept": "*/*",
    }
    if range_header:
        upstream_headers["Range"] = range_header

    async def iter_audio():
        timeout = httpx.Timeout(connect=15.0, read=None, write=15.0, pool=15.0)
        async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
            async with client.stream("GET", audio_url, headers=upstream_headers) as response:
                if response.status_code not in (200, 206):
                    logger.error(f"❌ Music proxy upstream status: {response.status_code}")
                    return
                async for chunk in response.aiter_bytes(16 * 1024):
                    if chunk:
                        yield chunk

    return StreamingResponse(
        iter_audio(),
        media_type=item.get("content_type", "audio/mp4"),
        headers={"Cache-Control": "no-store", "Accept-Ranges": "bytes", "Content-Disposition": "inline"},
    )


@app.get("/play_music")
async def play_music(song: str="random"):
    try:
        video_id = None
        title = "Unknown"
        
        if song.startswith("id:"):
            video_id = song.split("id:")[1]
        elif song.lower() == "random":
            try:
                results = ytmusic.get_liked_songs(limit=10)
                video_id = results['tracks'][0]['videoId']
            except:
                results = ytmusic.search("latest bollywood songs", filter="songs", limit=5)
                if results and isinstance(results, list) and len(results) > 0 and 'videoId' in results[0]:
                    video_id = results[0]['videoId']
        else:
            # ১. প্রথমে অফিশিয়াল YouTube API দিয়ে খুঁজবে (সবচেয়ে সেফ, ক্লাউডে ১০০% কাজ করবে)
            if youtube_api:
                try:
                    import html
                    # "song" শব্দটা জুড়ে দিলে ভালো রেজাল্ট আসে
                    req = youtube_api.search().list(part="snippet", maxResults=1, q=song + " song", type="video")
                    res = req.execute()
                    if res.get("items"):
                        video_id = res["items"][0]["id"]["videoId"]
                        title = html.unescape(res["items"][0]["snippet"]["title"])
                        logger.info(f"✅ Found via Official API: {title} ({video_id})")
                except Exception as e:
                    logger.error(f"⚠️ Official API search failed in play_music: {e}")

            # ২. যদি অফিশিয়াল API ফেইল করে, তাহলে ytmusicapi দিয়ে চেষ্টা করবে
            if not video_id:
                search_results = ytmusic.search(song, filter="songs", limit=3)
                if search_results and isinstance(search_results, list) and len(search_results) > 0 and 'videoId' in search_results[0]:
                    video_id = search_results[0]['videoId']
                    title = search_results[0].get('title', 'Unknown')
                    logger.info(f"✅ Found via ytmusicapi: {title} ({video_id})")

            # ৩. যদি সেটাও ফেইল করে, তাহলে yt-dlp এর নিজস্ব সার্চ ব্যবহার করবে (NoneType crash fix added)
            if not video_id:
                ydl_opts = {
                    'format': 'bestaudio/best',
                    'quiet': True,
                    'noplaylist': True,
                    'extractor_args': {
                        'youtube': {
                            'player_client': ['android_vr']
                        }
                    },
                }
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(f"ytsearch1:{song} song", download=False)
                    if info and isinstance(info, dict) and info.get('entries'):
                        entry = info['entries'][0]
                        if entry and isinstance(entry, dict):
                            video_id = entry.get('id')
                            title = entry.get('title', 'Unknown')
                            logger.info(f"✅ Found via yt-dlp search: {title} ({video_id})")

        if not video_id:
            raise HTTPException(status_code=404, detail="Song not found")

        # 🚀 ANTI-BOT BYPASS FOR RENDER CLOUD
        audio_url, final_title, media_ext = _extract_audio(video_id, fallback_title=title)

        stream_id = uuid.uuid4().hex[:12]
        if len(music_stream_cache) > 20:
            music_stream_cache.clear()
        music_stream_cache[stream_id] = {
            "audio_url": audio_url,
            "title": final_title,
            "video_id": video_id,
            "content_type": (
                "audio/mpeg" if media_ext == "mp3" else
                "audio/aac" if media_ext == "aac" else
                "audio/mp4" if media_ext in ("m4a", "mp4") else
                "audio/webm" if media_ext == "webm" else
                "application/octet-stream"
            ),
        }

        return {
            "success": True,
            "audio_url": audio_url,
            "stream_url": f"/stream_music?id={stream_id}",
            "stream_id": stream_id,
            "title": final_title,
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Music Error: {e}")
        raise HTTPException(status_code=500, detail=f"Extract Error: {str(e)}")


# ==========================================
# 🌐 WEB REMOTE ENDPOINTS (NEW)
# ==========================================
@app.get("/api/check_remote_command")
async def check_remote_command():
    global current_remote_song
    if current_remote_song:
        command = current_remote_song
        current_remote_song = None
        if command.startswith("__CMD__:"):
            return {"command": command.split(":", 1)[1]}
        return {"command": "play", "video_id": command}
    return {"command": "none"}


@app.post("/api/remote_play")
async def remote_play(request: Request):
    global current_remote_song
    data = await request.json()
    video_id = data.get("video_id")
    if video_id:
        current_remote_song = video_id
        return {"success": True, "message": "Command queued"}
    raise HTTPException(status_code=400, detail="Missing video_id")


@app.post("/api/remote_control")
async def remote_control(request: Request):
    global current_remote_song
    data = await request.json()
    command = str(data.get("command", "")).lower().strip()
    video_id = data.get("video_id")

    if command == "play" and video_id:
        current_remote_song = video_id
        return {"success": True, "message": "Play queued"}
    if command in ("toggle", "pause", "resume", "stop"):
        current_remote_song = "__CMD__:" + command
        return {"success": True, "message": f"{command} queued"}

    raise HTTPException(status_code=400, detail="Invalid remote command")


# 🔍 NEW: SEARCH API FOR REMOTE USING OFFICIAL YOUTUBE API
@app.get("/api/search_remote")
async def search_remote(q: str):
    if not youtube_api:
        logger.error("YouTube API is not initialized. Check .env file.")
        raise HTTPException(status_code=500, detail="Official YouTube API not configured in server.")
    
    try:
        # Call the Official YouTube Data API v3
        request = youtube_api.search().list(
            part="snippet",
            maxResults=20,  # Number of results to return
            q=q,
            type="video"  # We only want playable videos, not channels or playlists
        )
        response = request.execute()

        formatted_songs = []
        
        for item in response.get("items", []):
            try:
                video_id = item["id"]["videoId"]
                title = item["snippet"]["title"]
                
                # HTML unescape title (API sometimes returns entities like &amp;)
                import html
                title = html.unescape(title)
                
                artist_name = item["snippet"]["channelTitle"]
                
                # Get the best available thumbnail (medium is usually 320x180, high is 480x360)
                thumbnails = item["snippet"]["thumbnails"]
                thumb_url = 'https://via.placeholder.com/120'
                if "high" in thumbnails:
                    thumb_url = thumbnails["high"]["url"]
                elif "medium" in thumbnails:
                    thumb_url = thumbnails["medium"]["url"]
                elif "default" in thumbnails:
                    thumb_url = thumbnails["default"]["url"]
                    
                formatted_songs.append({
                    "video_id": video_id,
                    "title": title,
                    "artist": artist_name,
                    "thumbnail": thumb_url
                })
            except KeyError as e:
                logger.error(f"Missing key in API response item: {e}")
                continue

        return {"success": True, "songs": formatted_songs}
    
    except Exception as e:
        logger.error(f"Official Search Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/home_data")
async def get_home_data():
    if not ytmusic:
        raise HTTPException(status_code=500, detail="Music Auth not configured")
    try:
        home_sections = ytmusic.get_home(limit=6)
        if not isinstance(home_sections, list):
            return {"success": True, "sections": []}
            
        formatted_sections = []
        for section in home_sections:
            if not isinstance(section, dict): continue
            sec_title = section.get('title', 'Recommended')
            contents = section.get('contents', [])
            if not isinstance(contents, list): continue
                
            formatted_songs = []
            for item in contents:
                if not isinstance(item, dict): continue
                video_id = item.get('videoId')
                if not video_id: continue
                title = item.get('title', 'Unknown')
                
                artists = item.get('artists', [])
                artist_name = artists[0].get('name', 'Unknown') if (isinstance(artists, list) and len(artists) > 0 and isinstance(artists[0], dict)) else 'Unknown'
                    
                thumbnails = item.get('thumbnails', [])
                thumb_url = thumbnails[-1].get('url', '') if (isinstance(thumbnails, list) and len(thumbnails) > 0 and isinstance(thumbnails[-1], dict)) else ''
                    
                formatted_songs.append({
                    "video_id": video_id,
                    "title": title,
                    "artist": artist_name,
                    "thumbnail": thumb_url
                })
            
            if formatted_songs:
                formatted_sections.append({"section_title": sec_title, "songs": formatted_songs})
                
        return {"success": True, "sections": formatted_sections}
    except Exception as e:
        logger.error(f"Home Data Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ==========================================
# 🌐 HTML WEB UI
# ==========================================
@app.get("/remote", response_class=HTMLResponse)
async def serve_remote():
    html_content = """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>YouTube Music</title>
        <link href="https://fonts.googleapis.com/css2?family=Roboto:wght@400;500;700&display=swap" rel="stylesheet">
        <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Material+Symbols+Outlined:opsz,wght,FILL,GRAD@24,400,0,0" />
        <link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Material+Symbols+Rounded:opsz,wght,FILL,GRAD@24,400,1,0" />
        <style>
            :root {
                --yt-bg: #030303; --yt-surface: #212121; --yt-hover: #ffffff1a;
                --yt-text: #ffffff; --yt-sec: #aaaaaa; --yt-brand: #ff0000;
            }
            * { box-sizing: border-box; margin: 0; padding: 0; }
            body { font-family: 'Roboto', sans-serif; background-color: var(--yt-bg); color: var(--yt-text); display: flex; height: 100vh; overflow: hidden; }
            
            .sidebar { width: 240px; min-width: 240px; background-color: var(--yt-bg); display: flex; flex-direction: column; height: calc(100vh - 72px); padding: 12px; overflow-y: auto; z-index: 50; }
            .sidebar::-webkit-scrollbar { width: 8px; }
            .sidebar::-webkit-scrollbar-thumb { background: #333; border-radius: 4px; }
            .menu-btn { display: flex; align-items: center; gap: 16px; padding: 12px 16px; margin-bottom: 24px; cursor: pointer; }
            .logo { display: flex; align-items: center; gap: 4px; font-size: 22px; font-weight: 700; letter-spacing: -1px; }
            .logo .material-symbols-rounded { color: var(--yt-brand); font-size: 28px; }
            .nav-item { display: flex; align-items: center; gap: 16px; padding: 0 16px; height: 48px; border-radius: 8px; cursor: pointer; font-size: 15px; font-weight: 500; color: var(--yt-text); opacity: 0.8; transition: background 0.2s, opacity 0.2s; }
            .nav-item.active, .nav-item:hover { background-color: var(--yt-surface); opacity: 1; }
            .divider { height: 1px; background-color: #333; margin: 16px 0; }
            .new-playlist { display: flex; align-items: center; gap: 12px; height: 36px; padding: 0 16px; border-radius: 18px; background-color: var(--yt-hover); width: fit-content; font-size: 14px; font-weight: 500; cursor: pointer; margin-bottom: 16px; margin-left: 12px; }
            .playlist-item { display: flex; flex-direction: column; padding: 8px 16px; cursor: pointer; border-radius: 8px; }
            .playlist-item:hover { background-color: var(--yt-hover); }
            .pl-title { font-size: 14px; margin-bottom: 2px; }
            .pl-subtitle { font-size: 12px; color: var(--yt-sec); display: flex; align-items: center; gap: 4px;}
            
            .main-container { flex: 1; display: flex; flex-direction: column; height: calc(100vh - 72px); position: relative; }
            
            .topbar { height: 64px; display: flex; align-items: center; justify-content: space-between; padding: 0 32px; background-color: rgba(3, 3, 3, 0.9); backdrop-filter: blur(10px); position: absolute; top: 0; left: 0; right: 0; z-index: 1000; }
            .search-box { display: flex; align-items: center; gap: 12px; background-color: var(--yt-surface); border: 1px solid #333; border-radius: 8px; padding: 0 16px; height: 40px; width: 480px; color: var(--yt-sec); cursor: text; }
            .search-box input { background: transparent; border: none; outline: none; color: white; width: 100%; height: 100%; font-size: 15px; }
            .top-icons { display: flex; align-items: center; gap: 20px; }
            .profile-pic { width: 32px; height: 32px; border-radius: 50%; background: #4a148c; display: flex; justify-content: center; align-items: center; font-weight: bold; }

            .content { flex: 1; overflow-y: auto; padding: 80px 32px 40px 32px; position: relative; z-index: 1; }
            .content::-webkit-scrollbar { width: 10px; }
            .content::-webkit-scrollbar-thumb { background: #444; border-radius: 5px; }

            .chips-container { display: flex; gap: 12px; margin-bottom: 40px; overflow-x: auto; padding-bottom: 8px; -webkit-overflow-scrolling: touch; touch-action: pan-x; cursor: grab; user-select: none; }
            .chips-container::-webkit-scrollbar { display: none; }
            .chips-container:active { cursor: grabbing; }
            .chip { background-color: var(--yt-surface); border: 1px solid #333; padding: 8px 16px; border-radius: 8px; font-size: 14px; font-weight: 500; color: rgba(255,255,255,0.9); cursor: pointer; white-space: nowrap; transition: 0.2s; }
            .chip:hover { background-color: #333; }

            .section-header { display: flex; align-items: center; justify-content: space-between; margin-bottom: 20px; margin-top: 40px;}
            .section-title { font-size: 26px; font-weight: 700; letter-spacing: -0.5px;}
            .btn-outline { border: 1px solid #333; border-radius: 18px; padding: 6px 16px; font-size: 14px; font-weight: 500; cursor: pointer; }

            .list-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(350px, 1fr)); gap: 16px; }
            .list-item { display: flex; align-items: center; gap: 16px; padding: 8px; border-radius: 4px; cursor: pointer; }
            .list-item:hover { background-color: var(--yt-hover); }
            .list-item img { width: 48px; height: 48px; border-radius: 4px; object-fit: cover; }
            .list-item-info { display: flex; flex-direction: column; overflow: hidden; flex: 1;}
            .list-item-title { font-size: 15px; font-weight: 500; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; margin-bottom: 4px; }
            .list-item-subtitle { font-size: 14px; color: var(--yt-sec); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

            .carousel { display: flex; gap: 24px; overflow-x: auto; scroll-snap-type: x mandatory; padding-bottom: 16px; margin-right: -32px; padding-right: 32px; -webkit-overflow-scrolling: touch; touch-action: pan-x; cursor: grab; user-select: none; }
            
            .carousel::-webkit-scrollbar { height: 8px; display: block; }
            .carousel::-webkit-scrollbar-thumb { background: #444; border-radius: 4px; }
            .carousel::-webkit-scrollbar-track { background: transparent; }
            .carousel:active { cursor: grabbing; }
            
            .card { min-width: 200px; width: 200px; cursor: pointer; scroll-snap-align: start; }
            .card .img-wrapper { position: relative; width: 100%; aspect-ratio: 16/9; margin-bottom: 12px; border-radius: 8px; overflow: hidden;}
            .card img { width: 100%; height: 100%; object-fit: cover; transition: opacity 0.2s; }
            .card:hover img { opacity: 0.6; }
            .play-overlay { position: absolute; top: 50%; left: 50%; transform: translate(-50%, -50%); color: white; opacity: 0; transition: opacity 0.2s; font-size: 40px !important;}
            .card:hover .play-overlay { opacity: 1; }
            .card-title { font-size: 15px; font-weight: 500; margin-bottom: 4px; line-height: 1.3; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
            .card-subtitle { font-size: 14px; color: var(--yt-sec); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

            .player-bar { position: fixed; bottom: 0; left: 0; right: 0; height: 72px; background-color: var(--yt-surface); border-top: 1px solid #333; display: flex; align-items: center; justify-content: space-between; padding: 0 16px; z-index: 2000; }
            .player-controls { display: flex; align-items: center; gap: 16px; width: 250px; }
            .player-controls .material-symbols-rounded { font-size: 28px; cursor: pointer; color: var(--yt-text); opacity: 0.9;}
            .player-controls .play-btn { font-size: 40px; }
            .time-text { font-size: 12px; color: var(--yt-sec); }
            .player-center { display: flex; align-items: center; gap: 16px; flex: 1; justify-content: center; }
            .player-center img { width: 40px; height: 40px; border-radius: 4px; object-fit: cover; display: none;}
            .player-center-info { display: flex; flex-direction: column; overflow: hidden; max-width: 400px; text-align: left; }
            .p-title { font-size: 14px; font-weight: 500; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
            .p-artist { font-size: 13px; color: var(--yt-sec); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: flex; align-items: center; gap: 8px;}
            .player-right { display: flex; align-items: center; gap: 16px; width: 250px; justify-content: flex-end; color: var(--yt-sec);}
            .player-right .material-symbols-outlined { cursor: pointer; font-size: 20px;}
            .player-right .material-symbols-outlined:hover { color: white; }

            #loading-msg { text-align: center; color: var(--yt-sec); margin-top: 100px; font-size: 16px; }
            .progress-bar-container { position: absolute; top: -1px; left: 0; right: 0; height: 2px; background: #333; cursor: pointer;}
            .progress-bar-fill { height: 100%; background: #ff0000; width: 0%; transition: width 0.3s;}
            
            @media (max-width: 768px) {
                .sidebar { display: none; }
                .search-box { width: 100%; }
                .top-icons { display: none; }
            }
        </style>
    </head>
    <body>

        <div class="sidebar">
            <div class="menu-btn"><span class="material-symbols-outlined">menu</span><div class="logo"><span class="material-symbols-rounded">play_circle</span><span>Music</span></div></div>
            <div class="nav-item active" onclick="loadHomeData()"><span class="material-symbols-rounded">home</span> Home</div>
            <div class="nav-item"><span class="material-symbols-outlined">explore</span> Explore</div>
            <div class="nav-item"><span class="material-symbols-outlined">library_music</span> Library</div>
            <div class="divider"></div>
            <div class="new-playlist"><span class="material-symbols-outlined" style="font-size: 18px;">add</span> New playlist</div>
            <div class="playlist-item"><div class="pl-title">Liked Music</div><div class="pl-subtitle"><span class="material-symbols-rounded">push_pin</span> Auto playlist</div></div>
            <div class="playlist-item"><div class="pl-title">Episodes for Later</div><div class="pl-subtitle">Auto playlist</div></div>
        </div>

        <div class="main-container">
            <div class="topbar">
                <div class="search-box">
                    <span class="material-symbols-outlined">search</span>
                    <input type="text" id="search-input" placeholder="Search songs, albums, artists, podcasts">
                </div>
                <div class="top-icons">
                    <span class="material-symbols-outlined" style="cursor:pointer;">cast</span>
                    <div class="profile-pic">R</div>
                </div>
            </div>

            <div class="content">
                <div class="chips-container scroll-area">
                    <div class="chip">Podcasts</div><div class="chip">Workout</div><div class="chip">Feel good</div>
                    <div class="chip">Romance</div><div class="chip">Party</div><div class="chip">Energize</div>
                    <div class="chip">Relax</div><div class="chip">Commute</div><div class="chip">Sad</div>
                </div>

                <div id="loading-msg">Fetching your personal music data...</div>
                <div id="dynamic-content"></div>
            </div>
        </div>

        <div class="player-bar">
            <div class="progress-bar-container"><div class="progress-bar-fill" id="progress-fill"></div></div>
            <div class="player-controls">
                <span class="material-symbols-rounded" id="prev-btn" title="Previous">skip_previous</span>
                <span class="material-symbols-rounded play-btn" id="main-play-btn" title="Play/Pause">play_arrow</span>
                <span class="material-symbols-rounded" id="next-btn" title="Next">skip_next</span>
                <span class="time-text">0:00 / 0:00</span>
            </div>
            <div class="player-center">
                <img id="player-img" src="" alt="">
                <div class="player-center-info">
                    <div class="p-title" id="player-title">Not Playing</div>
                    <div class="p-artist" id="player-artist">Send a song to Alexa</div>
                </div>
                <div style="display:flex; gap:12px; margin-left:20px; color:#aaa;">
                    <span class="material-symbols-outlined" style="cursor:pointer; font-size:20px;">thumb_up</span>
                    <span class="material-symbols-outlined" style="cursor:pointer; font-size:20px;">thumb_down</span>
                    <span class="material-symbols-outlined" style="cursor:pointer; font-size:20px;">more_vert</span>
                </div>
            </div>
            <div class="player-right">
                <span class="material-symbols-outlined">volume_up</span>
                <span class="material-symbols-outlined">repeat</span>
                <span class="material-symbols-outlined">shuffle</span>
                <span class="material-symbols-outlined" style="margin-left: 8px;">open_in_full</span>
            </div>
        </div>

        <script>
            // Robust horizontal scrolling: wheel, trackpad and mouse/touch drag.
            document.addEventListener('wheel', function(e) {
                const el = e.target.closest('.carousel, .chips-container');
                if (!el || el.scrollWidth <= el.clientWidth) return;
                const delta = Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : e.deltaY;
                if (delta !== 0) { e.preventDefault(); el.scrollLeft += delta; }
            }, { passive: false });

            function initHorizontalScrollers() {
                document.querySelectorAll('.carousel, .chips-container').forEach(el => {
                    el.style.cursor = 'grab';
                    let down = false, startX = 0, startScroll = 0;
                    el.addEventListener('pointerdown', e => {
                        down = true; startX = e.clientX; startScroll = el.scrollLeft;
                        el.setPointerCapture?.(e.pointerId); el.style.cursor = 'grabbing';
                    });
                    el.addEventListener('pointermove', e => {
                        if (!down) return;
                        el.scrollLeft = startScroll - (e.clientX - startX);
                    });
                    const stop = () => { down = false; el.style.cursor = 'grab'; };
                    el.addEventListener('pointerup', stop);
                    el.addEventListener('pointercancel', stop);
                    el.addEventListener('pointerleave', stop);
                });
            }

            // Handle Real Search
            document.getElementById('search-input').addEventListener('keypress', async function (e) {
                if (e.key === 'Enter') {
                    let query = this.value.trim();
                    if(query !== "") {
                        document.getElementById('loading-msg').style.display = 'block';
                        document.getElementById('loading-msg').innerText = `Searching for "${query}"...`;
                        document.getElementById('dynamic-content').innerHTML = '';
                        
                        try {
                            const response = await fetch('/api/search_remote?q=' + encodeURIComponent(query));
                            const data = await response.json();
                            
                            document.getElementById('loading-msg').style.display = 'none';
                            
                            if (data.success && data.songs.length > 0) {
                                let html = `<div class="section-header"><div class="section-title">Search Results</div></div><div class="list-grid">`;
                                data.songs.forEach(song => {
                                    const safeTitle = song.title.replace(/'/g, "\\'");
                                    const safeArtist = song.artist.replace(/'/g, "\\'");
                                    const safeThumb = song.thumbnail.replace(/'/g, "\\'");
                                    html += `
                                    <div class="list-item" onclick="playSong('${song.video_id}', '${safeTitle}', '${safeArtist}', '${safeThumb}')">
                                        <img src="${song.thumbnail}" loading="lazy">
                                        <div class="list-item-info">
                                            <div class="list-item-title">${song.title}</div>
                                            <div class="list-item-subtitle">${song.artist}</div>
                                        </div>
                                    </div>`;
                                });
                                html += `</div>`;
                                document.getElementById('dynamic-content').innerHTML = html;
                            } else {
                                document.getElementById('dynamic-content').innerHTML = '<div style="color:#aaa; text-align:center; font-size: 16px; margin-top: 20px;">No songs found. Try a different search.</div>';
                            }
                        } catch(err) {
                            document.getElementById('loading-msg').innerText = 'Search failed.';
                        }
                    }
                }
            });

            async function loadHomeData() {
                document.getElementById('search-input').value = "";
                document.getElementById('loading-msg').style.display = 'block';
                document.getElementById('loading-msg').innerText = 'Fetching your personal music data...';
                document.getElementById('dynamic-content').innerHTML = '';
                
                try {
                    const response = await fetch('/api/home_data');
                    const data = await response.json();
                    
                    document.getElementById('loading-msg').style.display = 'none';
                    let finalHtml = '';
                    
                    if (data.success && data.sections.length > 0) {
                        data.sections.forEach((section, index) => {
                            let isQuickPicks = section.section_title.toLowerCase().includes("quick picks");
                            finalHtml += `
                                <div class="section-header">
                                    <div class="section-title">${section.section_title}</div>
                                </div>`;
                                
                            if (isQuickPicks || index === 0) {
                                finalHtml += `<div class="list-grid">`;
                                section.songs.forEach(song => {
                                    const safeTitle = song.title.replace(/'/g, "\\'");
                                    const safeArtist = song.artist.replace(/'/g, "\\'");
                                    const safeThumb = song.thumbnail.replace(/'/g, "\\'");
                                    finalHtml += `
                                    <div class="list-item" onclick="playSong('${song.video_id}', '${safeTitle}', '${safeArtist}', '${safeThumb}')">
                                        <img src="${song.thumbnail}" loading="lazy">
                                        <div class="list-item-info">
                                            <div class="list-item-title">${song.title}</div>
                                            <div class="list-item-subtitle">${song.artist}</div>
                                        </div>
                                    </div>`;
                                });
                                finalHtml += `</div>`;
                            } else {
                                finalHtml += `<div class="carousel">`;
                                section.songs.forEach(song => {
                                    const safeTitle = song.title.replace(/'/g, "\\'");
                                    const safeArtist = song.artist.replace(/'/g, "\\'");
                                    const safeThumb = song.thumbnail.replace(/'/g, "\\'");
                                    finalHtml += `
                                    <div class="card" onclick="playSong('${song.video_id}', '${safeTitle}', '${safeArtist}', '${safeThumb}')">
                                        <div class="img-wrapper">
                                            <img src="${song.thumbnail}" loading="lazy">
                                            <span class="material-symbols-rounded play-overlay">play_arrow</span>
                                        </div>
                                        <div class="card-title">${song.title}</div>
                                        <div class="card-subtitle">${song.artist}</div>
                                    </div>`;
                                });
                                finalHtml += `</div>`;
                            }
                        });
                        document.getElementById('dynamic-content').innerHTML = finalHtml;
                    } else {
                        document.getElementById('dynamic-content').innerHTML = '<div style="color:#aaa;">No data found.</div>';
                    }
                } catch (error) {
                    document.getElementById('loading-msg').innerText = 'Failed to load data.';
                }
            }

            let currentVideoId = null;
            let isRemotePlaying = false;

            function updatePlayButton() {
                document.getElementById('main-play-btn').innerText = isRemotePlaying ? 'pause' : 'play_arrow';
            }

            async function queueRemoteCommand(command, videoId = null) {
                const response = await fetch('/api/remote_control', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ command, video_id: videoId })
                });
                if (!response.ok) throw new Error('Remote command failed');
                return response.json();
            }

            async function playSong(videoId, title, artist, thumbUrl) {
                currentVideoId = videoId;
                isRemotePlaying = true;
                updatePlayButton();
                document.getElementById('player-img').src = thumbUrl;
                document.getElementById('player-img').style.display = 'block';
                document.getElementById('player-title').innerText = title;
                document.getElementById('player-artist').innerHTML = `${artist} &nbsp;•&nbsp; <span style="color:#ff0000;">Connecting to Alexa...</span>`;
                document.getElementById('progress-fill').style.width = '10%';

                try {
                    await queueRemoteCommand('play', videoId);
                    document.getElementById('player-artist').innerHTML = `${artist} &nbsp;•&nbsp; Playing on ESP32 Speaker`;
                    document.getElementById('progress-fill').style.width = '30%';
                } catch (error) {
                    isRemotePlaying = false; updatePlayButton();
                    document.getElementById('player-artist').innerHTML = `${artist} &nbsp;•&nbsp; <span style="color:red;">Network Error</span>`;
                }
            }

            document.getElementById('main-play-btn').addEventListener('click', async () => {
                if (!currentVideoId) return;
                try {
                    await queueRemoteCommand('toggle');
                    isRemotePlaying = !isRemotePlaying;
                    updatePlayButton();
                } catch (e) { console.error('Play/Pause error:', e); }
            });

            document.getElementById('prev-btn').addEventListener('click', () => console.log('Previous requires a queue.'));
            document.getElementById('next-btn').addEventListener('click', () => console.log('Next requires a queue.'));

            loadHomeData().then(() => initHorizontalScrollers());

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
    if not text: raise HTTPException(status_code=400, detail="Text required")
    if user_msg and user_msg.strip():
        asyncio.create_task(save_to_drive(user_msg, text))

    try:
        communicate = edge_tts.Communicate(text, "en-IN-NeerjaNeural")
        audio_bytes = bytearray()
        
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_bytes.extend(chunk["data"])
        
        return Response(
            content=bytes(audio_bytes),
            media_type="audio/mpeg",
            headers={
                "Content-Length": str(len(audio_bytes)),
                "Connection": "close"
            }
        )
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
            if chunk["type"] == "audio":
                audio_bytes.extend(chunk["data"])
                
        if len(tts_cache) > 5:
            tts_cache.clear()
            
        tts_cache[text_id] = bytes(audio_bytes)
        
        if user_msg and user_msg.strip():
            asyncio.create_task(save_to_drive(user_msg, text))
            
        return {"id": text_id}
    except Exception as e:
        logger.error(f"Prepare Error: {e}")
        raise HTTPException(status_code=400, detail=str(e))


# ==========================================
# 3. STREAM TTS 
# ==========================================
@app.get("/stream_tts")
async def stream_tts(id: str):
    if id not in tts_cache:
        raise HTTPException(status_code=404, detail="ID not found or expired")
        
    audio_bytes = tts_cache[id]
    return Response(
        content=audio_bytes,
        media_type="audio/mpeg",
        headers={
            "Content-Length": str(len(audio_bytes)),
            "Connection": "close"
        }
    )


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
            if chunk["type"] == "audio":
                audio_bytes.extend(chunk["data"])
        return Response(
            content=bytes(audio_bytes),
            media_type="audio/mpeg",
            headers={
                "Content-Length": str(len(audio_bytes)),
                "Connection": "close"
            }
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
