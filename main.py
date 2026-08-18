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

youtube_api = None
if YOUTUBE_API_KEY:
    try:
        youtube_api = build('youtube', 'v3', developerKey=YOUTUBE_API_KEY)
    except Exception as e:
        logger.error(f"❌ YouTube API Error: {e}")

tts_cache = {}
current_remote_song = None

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


# ==========================================
# 🎵 MUSIC STREAMING API (WITH COOKIES BYPASS)
# ==========================================
@app.get("/play_music")
async def play_music(song: str="random"):
    try:
        video_id = None
        title = "Unknown"
        
        if song.startswith("id:"):
            video_id = song.split("id:")[1]
        else:
            if youtube_api:
                try:
                    import html
                    req = youtube_api.search().list(part="snippet", maxResults=1, q=song + " song", type="video")
                    res = req.execute()
                    if res.get("items"):
                        video_id = res["items"][0]["id"]["videoId"]
                        title = html.unescape(res["items"][0]["snippet"]["title"])
                except: pass

            if not video_id and ytmusic:
                try:
                    search_results = ytmusic.search(song, filter="songs", limit=1)
                    if search_results and 'videoId' in search_results[0]:
                        video_id = search_results[0]['videoId']
                        title = search_results[0].get('title', 'Unknown')
                except: pass

            if not video_id:
                ydl_opts = {'format': 'bestaudio/best', 'quiet': True, 'noplaylist': True}
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(f"ytsearch1:{song} song", download=False)
                    if info and 'entries' in info and len(info['entries']) > 0:
                        video_id = info['entries'][0].get('id')
                        title = info['entries'][0].get('title', 'Unknown')

        if not video_id:
            raise HTTPException(status_code=404, detail="Song not found")

        # 🚀 THE MAGIC: Cookie bypass configuration
        ydl_opts = {
            'format': 'bestaudio[ext=m4a]/bestaudio/best',
            'quiet': True,
            'no_warnings': True,
            'noplaylist': True,
            'extractor_args': {'youtube': {'client': ['android', 'ios']}}
        }
        
        # 🚀 FORCE USE COOKIES
        if os.path.exists("cookies.txt"):
            ydl_opts['cookiefile'] = 'cookies.txt'
        else:
            logger.error("❌ cookies.txt NOT FOUND on server!")
            
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
            if not info: raise Exception("yt-dlp returned None")
            audio_url = info.get('url')
            final_title = info.get('title', title)
        
        return {"success": True, "audio_url": audio_url, "title": final_title}
    
    except Exception as e:
        logger.error(f"Music Error: {e}")
        raise HTTPException(status_code=500, detail=f"Extract Error: {str(e)}")


# ==========================================
# 🌐 WEB REMOTE ENDPOINTS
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
    # To keep this clean, your previous full HTML UI string goes here exactly as it was.
    html_content = """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>YouTube Music Remote</title>
        <style>body{background:#000;color:#fff;font-family:sans-serif;text-align:center;padding:50px;}</style>
    </head>
    <body>
        <h1>Remote UI is active!</h1>
        <p>Please use the previous HTML content here.</p>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)


# ==========================================
# TTS APIs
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


@app.get("/stream_tts")
async def stream_tts(id: str):
    if id not in tts_cache: raise HTTPException(status_code=404, detail="ID not found")
    return Response(content=tts_cache[id], media_type="audio/mpeg", headers={"Connection": "close"})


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
