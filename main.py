from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import StreamingResponse
import edge_tts
import httpx
import urllib.parse
import logging
import asyncio

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI()

APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

async def save_to_drive(user_msg: str, ai_msg: str):
    """Save conversation to Google Sheets via Apps Script"""
    if not user_msg or not user_msg.strip():
        logger.warning("⏭️ Empty user_msg, skipping save")
        return
    
    # Skip system messages
    system_msgs = ["System Booting", "System Status", "System Ready", "Alarm Triggered", "Audio Prompt"]
    if user_msg in system_msgs:
        logger.info(f"⏭️ Skipping system message: {user_msg}")
        return
    
    try:
        encoded_user = urllib.parse.quote(user_msg, safe='')
        encoded_ai = urllib.parse.quote(ai_msg, safe='')
        url = f"{APPS_SCRIPT_URL}?action=save_chat&user_msg={encoded_user}&ai_msg={encoded_ai}"
        
        logger.info(f"📤 Saving to Drive...")
        logger.info(f"   User: {user_msg[:50]}...")
        logger.info(f"   AI: {ai_msg[:50]}...")
        
        async with httpx.AsyncClient(follow_redirects=True, timeout=30.0) as client:
            response = await client.get(url)
            logger.info(f"✅ Drive Response: {response.status_code}")
            
            if response.status_code == 200:
                logger.info(f"   Content: {response.text[:200]}")
            else:
                logger.error(f"   Failed: {response.text[:200]}")
                
    except Exception as e:
        logger.error(f"❌ Drive save error: {str(e)}")

@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check(): 
    return {"status": "ok"}

@app.get("/tts")
async def generate_tts(
    text: str, 
    user_msg: str = "", 
    background_tasks: BackgroundTasks = None,
    request: Request = None
):
    if not text: 
        raise HTTPException(status_code=400, detail="Text parameter required")
    
    # Log incoming request
    client_ip = request.client.host if request else "unknown"
    logger.info(f"📥 TTS Request from {client_ip}")
    logger.info(f"   user_msg: '{user_msg}'")
    logger.info(f"   text length: {len(text)} chars")
    
    # 🚀 CRITICAL FIX: Save to Drive
    if user_msg and user_msg.strip():
        if background_tasks is not None:
            background_tasks.add_task(save_to_drive, user_msg, text)
            logger.info("✅ Background task added for Drive save")
        else:
            # Fallback: create task manually
            logger.warning("⚠️ background_tasks is None, using asyncio.create_task")
            asyncio.create_task(save_to_drive(user_msg, text))
    else:
        logger.info("⏭️ No user_msg, skipping Drive save")

    try:
        communicate = edge_tts.Communicate(text, "en-US-AriaNeural")
        
        async def audio_stream():
            chunk_count = 0
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    chunk_count += 1
                    yield chunk["data"]
            
            logger.info(f"📊 Streamed {chunk_count} audio chunks")
            # Natural end - no need for RuntimeError
        
        return StreamingResponse(
            audio_stream(), 
            media_type="audio/mpeg",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "close"  # 🚀 Force close after stream ends
            }
        )
        
    except Exception as e:
        logger.error(f"❌ TTS Error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
