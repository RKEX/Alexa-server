from fastapi import FastAPI, BackgroundTasks, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse
import edge_tts
import httpx
import urllib.parse
import asyncio

app = FastAPI()

APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

# ড্রাইভ সেভ ফাংশন
async def save_to_drive(user_msg: str, ai_msg: str):
    if not user_msg:
        user_msg = "Audio Prompt"
    try:
        url = f"{APPS_SCRIPT_URL}?action=save_chat&user_msg={urllib.parse.quote(user_msg)}&ai_msg={urllib.parse.quote(ai_msg)}"
        async with httpx.AsyncClient(follow_redirects=True) as client:
            await client.get(url, timeout=20.0)
            print("✅ Successfully saved to Google Drive via Render")
    except Exception as e:
        print(f"❌ Failed to save to Drive: {e}")

# UptimeRobot-এর জন্য হেলথ চেক
@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check():
    return {"status": "ok", "message": "Server is awake and healthy!"}

# =======================================================
# 🚀 NEW: WebSocket True Real-Time Endpoint (Zero Latency)
# =======================================================
@app.websocket("/ws/tts")
async def websocket_tts(websocket: WebSocket, text: str, user_msg: str = ""):
    await websocket.accept()
    
    # ব্যাকগ্রাউন্ডে ড্রাইভ সেভ টাস্ক রান করানো হচ্ছে (যেন অডিওতে কোনো ডিলে না হয়)
    asyncio.create_task(save_to_drive(user_msg, text))

    try:
        voice = "en-US-AriaNeural"
        communicate = edge_tts.Communicate(text, voice)
        
        # সার্ভার শব্দ তৈরি করার সাথে সাথেই ESP32-কে বাইনারি ডেটা পুশ করবে
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                await websocket.send_bytes(chunk["data"])
        
        # অডিও জেনারেট করা শেষ হলে সার্ভার নিজে থেকে কানেকশন ক্লোজ করে দেবে
        await websocket.close(code=1000)
        
    except WebSocketDisconnect:
        print("ESP32 Client disconnected early")
    except Exception as e:
        print(f"WebSocket Error: {e}")
        try:
            await websocket.close(code=1011)
        except:
            pass

# (বিকল্প হিসেবে পুরোনো HTTP এন্ডপয়েন্টটা নিচে রাখা হলো, যদি কখনো দরকার পড়ে)
@app.get("/tts")
async def generate_tts_http(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    if not text:
        raise HTTPException(status_code=400, detail="Text parameter is required")
    if background_tasks:
        background_tasks.add_task(save_to_drive, user_msg, text)
    try:
        voice = "en-US-AriaNeural"
        communicate = edge_tts.Communicate(text, voice)
        async def audio_stream():
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    yield chunk["data"]
        return StreamingResponse(audio_stream(), media_type="audio/mpeg")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))