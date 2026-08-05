from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import StreamingResponse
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
    
    # 🚀 FIX: "Audio Prompt" সরানো হয়েছে, তাই এবার ইউজারের ভয়েস কমান্ড সেভ হবে!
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
async def health_check(): 
    return {"status": "ok"}

@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    if not text: raise HTTPException(status_code=400, detail="Text required")
    
    # 🚀 FIX: ব্যাকগ্রাউন্ড টাস্ক সাথে সাথে ফায়ার করা হচ্ছে
    if user_msg and user_msg.strip():
        asyncio.create_task(save_to_drive(user_msg, text))

    try:
        communicate = edge_tts.Communicate(text, "en-US-AriaNeural", rate="-15%")
        
        async def audio_stream():
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    yield chunk["data"]
        
        return StreamingResponse(
            audio_stream(), 
            media_type="audio/mpeg",
            headers={"Cache-Control": "no-cache", "Connection": "close"} # 🚀 Smart EOF Signal পাঠাবে
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
