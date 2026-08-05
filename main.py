from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import StreamingResponse
import edge_tts
import httpx
import urllib.parse

app = FastAPI()

APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

async def save_to_drive(user_msg: str, ai_msg: str):
    if not user_msg: return
    try:
        url = f"{APPS_SCRIPT_URL}?action=save_chat&user_msg={urllib.parse.quote(user_msg)}&ai_msg={urllib.parse.quote(ai_msg)}"
        async with httpx.AsyncClient(follow_redirects=True) as client:
            await client.get(url, timeout=20.0)
    except Exception: pass

@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check(): return {"status": "ok"}

@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    if not text: raise HTTPException(status_code=400)
    if background_tasks and user_msg:
        background_tasks.add_task(save_to_drive, user_msg, text)

    try:
        communicate = edge_tts.Communicate(text, "en-US-AriaNeural")
        
        async def audio_stream():
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    yield chunk["data"]
            
            # 🚀 THE MAGIC KILL-SWITCH: অডিও পাঠানো শেষ হলেই জোর করে কানেকশন কাটবে!
            raise RuntimeError("Force_Disconnect_For_ESP32_Mic_Ready")

        return StreamingResponse(audio_stream(), media_type="audio/mpeg")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
