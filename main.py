from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import Response
import edge_tts
import httpx
import urllib.parse
import logging
import asyncio

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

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
        communicate = edge_tts.Communicate(text, "en-US-AriaNeural", rate="-15%")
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
# 2. BOOT TTS (Separated by Steps for Delays)
# ==========================================
@app.get("/boot_tts")
async def generate_boot_tts(step: int = 1):
    logger.info(f"🚀 Boot TTS request received — step: {step}")
    
    # স্টেপ অনুযায়ী বুট টেক্সট আলাদা করা হলো, যাতে ESP32 নিজের মতো গ্যাপ দিতে পারে
    if step == 1:
        boot_text = "Arc Reactor starting."
    elif step == 2:
        boot_text = "Wi-Fi connected."
    elif step == 3:
        boot_text = "Hardware initialized."
    elif step == 4:
        boot_text = "Alexa online boss. How can I assist you today?"
    else:
        boot_text = "System ready."
    
    try:
        communicate = edge_tts.Communicate(boot_text, "en-US-AriaNeural", rate="-15%")
        audio_bytes = bytearray()
        
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_bytes.extend(chunk["data"])
        
        if len(audio_bytes) == 0:
            logger.error(f"❌ Boot TTS step {step}: generated 0 bytes of audio!")
            raise HTTPException(status_code=500, detail="Empty audio generated")
        
        logger.info(f"✅ Boot TTS step {step}: {len(audio_bytes)} bytes generated successfully.")
        
        return Response(
            content=bytes(audio_bytes),
            media_type="audio/mpeg",
            headers={
                "Content-Length": str(len(audio_bytes)),
                "Connection": "close"
            }
        )
    except Exception as e:
        logger.error(f"❌ Boot TTS step {step} error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
