from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import StreamingResponse
import edge_tts
import httpx
import urllib.parse

app = FastAPI()

APPS_SCRIPT_URL = "https://script.google.com/macros/s/AKfycbwRwNIy_Rk-bi4c2KrJGGilmBi7VJYytRkHRFLd6NaRCH9TugQ5LJ-pNX5ol0m6i7Yb/exec"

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

@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check():
    return {"status": "ok", "message": "Server is awake and healthy!"}

@app.get("/tts")
async def generate_tts(text: str, user_msg: str = "", background_tasks: BackgroundTasks = None):
    if not text:
        raise HTTPException(status_code=400, detail="Text parameter is required")

    if background_tasks:
        background_tasks.add_task(save_to_drive, user_msg, text)

    try:
        voice = "en-US-AriaNeural"
        communicate = edge_tts.Communicate(text, voice)

        # 🚀 FAST CHUNK STREAMING (১ কিলোবাইট অডিও হলেই সাথে সাথে পুশ করবে)
        async def audio_stream():
            buffer = bytearray()
            async for chunk in communicate.stream():
                if chunk["type"] == "audio":
                    buffer.extend(chunk["data"])
                    if len(buffer) >= 1024:  # 1KB Chunk
                        yield bytes(buffer)
                        buffer.clear()
            if buffer:
                yield bytes(buffer)

        return StreamingResponse(
            audio_stream(),
            media_type="audio/mpeg",
            headers={"Connection": "close"} # স্ট্রিমিং শেষ হলে কানেকশন কাটবে
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
