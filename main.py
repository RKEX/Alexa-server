from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import Response
import edge_tts
import httpx
import urllib.parse
import logging
import asyncio
import uuid

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

<<<<<<< HEAD
# 🚀 NEW: Keeps the fully generated audio ready. No 404 reconnect drops!
=======
# ytmusicapi client (সার্ভার স্টার্ট হওয়ার সময় একবার ইনিশিয়ালাইজ হবে)
# নিশ্চিত করুন আপনার সার্ভারে 'oauth.json' ফাইলটি আছে ok
try:
    ytmusic = YTMusic("oauth.json")
except Exception as e:
    logger.error(f"YTMusic Auth Error: {e}")
    ytmusic = None

>>>>>>> d7d3e8f0d7ff9a62d2822c00b9a8717fffe9a382
tts_cache = {}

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
# 1. NORMAL TTS (Untouched, works perfectly)
# ==========================================
@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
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
# 2. PREPARE TTS (Generates the FULL audio in background first)
# ==========================================
@app.post("/prepare_tts")
async def prepare_tts(request: Request):
    try:
        data = await request.json()
        text = data.get("text", "")
        user_msg = data.get("user_msg", "")
        
        text_id = str(uuid.uuid4())[:8]
        
        # Build the bytearray right now so the ESP32 doesn't have to wait during playback!
        communicate = edge_tts.Communicate(text, "en-IN-NeerjaNeural")
        audio_bytes = bytearray()
        
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_bytes.extend(chunk["data"])
                
        # Smart cleanup: prevents memory leaks but avoids premature 404s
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
# 3. STREAM TTS (Serves the pre-built bytearray instantly)
# ==========================================
@app.get("/stream_tts")
async def stream_tts(id: str):
    if id not in tts_cache:
        raise HTTPException(status_code=404, detail="ID not found or expired")
        
    # 🚀 We DO NOT pop() here anymore! The Audio Library can reconnect safely if it wants to.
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
# 4. BOOT TTS (Untouched, Fully Separated)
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

