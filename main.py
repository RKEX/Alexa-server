from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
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
    system_msgs = ["System Booting", "System Status", "System Ready", "Alarm Triggered", "Audio Prompt"]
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
async def health_check(): 
    return {"status": "ok"}

# ============================================================
# 🚀 BOOT TTS - Content-Length approach (NO buffer ghosting)
# ============================================================
@app.get("/tts_boot")
async def generate_tts_boot(text: str, user_msg: str = ""):
    if not text: 
        raise HTTPException(status_code=400, detail="Text required")
    
    logger.info(f"📥 BOOT TTS: '{text[:60]}...'")
    
    try:
        communicate = edge_tts.Communicate(text, "en-US-AriaNeural", rate="-15%")
        audio_bytes = bytearray()
        
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_bytes.extend(chunk["data"])
        
        logger.info(f"📊 BOOT TTS: {len(audio_bytes)} bytes sent")
        
        return Response(
            content=bytes(audio_bytes),
            media_type="audio/mpeg",
            headers={
                "Content-Length": str(len(audio_bytes)),
                "Connection": "close"
            }
        )
    except Exception as e:
        logger.error(f"❌ Boot TTS Error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))

# ============================================================
# 🚀 REGULAR TTS - Streaming approach (for normal use)
# ============================================================
@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    if not text: 
        raise HTTPException(status_code=400, detail="Text required")
    
    logger.info(f"📥 REGULAR TTS: '{text[:60]}...'")
    
    if user_msg and user_msg.strip():
        asyncio.create_task(save_to_drive(user_msg, text))

    try:
        communicate = edge_tts.Communicate(text, "en-US-AriaNeural", rate="-15%")
        
        async def audio_stream():
            chunk_count = 0
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    chunk_count += 1
                    yield chunk["data"]
            logger.info(f"📊 Streamed {chunk_count} audio chunks")
        
        return StreamingResponse(
            audio_stream(),
            media_type="audio/mpeg",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "close"
            }
        )
        
    except Exception as e:
        logger.error(f"❌ TTS Error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
