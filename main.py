from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import StreamingResponse
import edge_tts
import io
import httpx
import urllib.parse

app = FastAPI()

# আপনার Google Apps Script URL (ESP32 কোড থেকে নেওয়া)
APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

# 1. Background Task: Save to Drive
async def save_to_drive(user_msg: str, ai_msg: str):
    if not user_msg:
        user_msg = "Audio Prompt"
    try:
        url = f"{APPS_SCRIPT_URL}?action=save_chat&user_msg={urllib.parse.quote(user_msg)}&ai_msg={urllib.parse.quote(ai_msg)}"
        # ব্যাকগ্রাউন্ডে কল হবে, তাই মেইন অডিও স্ট্রিমিংয়ে কোনো ডিলে হবে না
        async with httpx.AsyncClient(follow_redirects=True) as client:
            await client.get(url, timeout=20.0)
            print("✅ Successfully saved to Google Drive via Render")
    except Exception as e:
        print(f"❌ Failed to save to Drive: {e}")

# 2. Uptime Monitoring Endpoint (UptimeRobot-এর জন্য)
@app.get("/health")
async def health_check():
    return {"status": "ok", "message": "Server is awake and healthy!"}

# 3. TTS + Background Drive Save Endpoint (Natural Female Voice)
@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    if not text:
        raise HTTPException(status_code=400, detail="Text parameter is required")

    # ড্রাইভ সেভের কাজটা ব্যাকগ্রাউন্ডে দিয়ে দেওয়া হলো
    if background_tasks:
        background_tasks.add_task(save_to_drive, user_msg, text)

    try:
        # 100% ন্যাচারাল ফিমেল ভয়েস (Aria)
        voice = "en-US-AriaNeural"
        communicate = edge_tts.Communicate(text, voice)
        audio_bytes = io.BytesIO()

        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_bytes.write(chunk["data"])

        audio_bytes.seek(0)
        
        return StreamingResponse(
            audio_bytes, 
            media_type="audio/mpeg",
            headers={"Content-Disposition": "inline; filename=speech.mp3"}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
