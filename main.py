from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import Response, JSONResponse
from ytmusicapi import YTMusic
import yt_dlp
import edge_tts
import httpx
import urllib.parse
import logging
import asyncio
import uuid

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

# আপনার Apps Script URL
APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

# ytmusicapi client (সার্ভার স্টার্ট হওয়ার সময় একবার ইনিশিয়ালাইজ হবে)
# নিশ্চিত করুন আপনার সার্ভারে 'oauth.json' ফাইলটি আছে ok
try:
    ytmusic = YTMusic("oauth.json")
except Exception as e:
    logger.error(f"YTMusic Auth Error: {e}")
    ytmusic = None

tts_cache = {}

# [আপনার আগের সেভ ফাংশন এবং হেলথ চেক এখানে থাকবে...]
async def save_to_drive(user_msg: str, ai_msg: str):
    # ... (পূর্বের কোড) ...
    pass

@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check(): return {"status": "ok"}

# ==========================================
# 🚀 NEW: MUSIC STREAMING ENGINE
# ==========================================
@app.get("/play_music")
async def play_music(song: str = "random"):
    if not ytmusic:
        raise HTTPException(status_code=500, detail="Music Auth not configured")
    
    try:
        # ১. গান বা সাজেশন খোঁজা
        if song == "random":
            # আপনার লাইব্রেরি থেকে 'Your Likes' বা 'Supermix' থেকে গান নেওয়া
            results = ytmusic.get_liked_songs(limit=10)
            video_id = results['tracks'][0]['videoId']
        else:
            search_results = ytmusic.search(song, filter="songs", limit=1)
            video_id = search_results[0]['videoId']
        
        # ২. yt-dlp দিয়ে ডাইরেক্ট অডিও লিংক বের করা
        ydl_opts = {
            'format': 'bestaudio/best',
            'quiet': True,
        }
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
            audio_url = info['url']
        
        return {"success": True, "audio_url": audio_url, "title": info['title']}
    
    except Exception as e:
        logger.error(f"Music Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# ==========================================
# আপনার TTS ফাংশনগুলো আগের মতোই থাকবে
# ==========================================
@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    # ... (পূর্বের কোড) ...
    pass

@app.post("/prepare_tts")
async def prepare_tts(request: Request):
    # ... (পূর্বের কোড) ...
    pass

@app.get("/stream_tts")
async def stream_tts(id: str):
    # ... (পূর্বের কোড) ...
    pass

@app.get("/boot_tts")
async def generate_boot_tts():
    # ... (পূর্বের কোড) ...
    pass
