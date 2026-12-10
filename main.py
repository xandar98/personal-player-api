import os
import json
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from pyrogram import Client, filters

API_ID = int(os.environ.get("API_ID"))
API_HASH = os.environ.get("API_HASH")
BOT_TOKEN = os.environ.get("BOT_TOKEN")
ALLOWED_CHANNEL_ID = int(os.environ.get("CHANNEL_ID", "0"))

DB_FILE = "media_library.json"

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

bot = Client(
    "personal_player_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    workers=8
)

def load_db():
    if os.path.exists(DB_FILE):
        with open(DB_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return []

def save_db(data):
    with open(DB_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

def extract_media_info(message):
    media = message.audio or message.video or message.document
    if not media:
        return None

    mime = getattr(media, "mime_type", "") or ""
    file_name = getattr(media, "file_name", "") or ""
    valid_ext = (".mp4", ".mkv", ".webm", ".mov", ".avi", ".mp3", ".flac", ".m4a", ".wav")

    if not (mime.startswith("audio/") or mime.startswith("video/") or file_name.lower().endswith(valid_ext)):
        return None

    is_video = mime.startswith("video/") or file_name.lower().endswith((".mp4", ".mkv", ".webm", ".mov", ".avi"))
    media_type = "video" if is_video else "audio"
    title = getattr(media, "title", None) or file_name or f"Media {message.id}"
    performer = getattr(media, "performer", "Film / Video" if is_video else "Unknown Artist")
    duration = getattr(media, "duration", 0)
    stream_mime = "video/mp4" if file_name.lower().endswith(".mkv") else (mime or "application/octet-stream")

    return {
        "id": f"{message.chat.id}_{message.id}",
        "chat_id": message.chat.id,
        "msg_id": message.id,
        "type": media_type,
        "title": title,
        "artist": performer,
        "duration": duration,
        "size": media.file_size,
        "mime": stream_mime
    }

@bot.on_message(filters.channel & (filters.audio | filters.document | filters.video))
async def index_media(client, message):
    if ALLOWED_CHANNEL_ID != 0 and message.chat.id != ALLOWED_CHANNEL_ID:
        return

    info = extract_media_info(message)
    if not info:
        return

    library = load_db()
    if not any(item["id"] == info["id"] for item in library):
        library.insert(0, info)
        save_db(library)

@app.on_event("startup")
async def startup_event():
    await bot.start()

@app.on_event("shutdown")
async def shutdown_event():
    await bot.stop()

@app.get("/")
async def home():
    return {"status": "Personal Player Streaming Server is Live"}

# Server restart hole purono channel message auto-sync korar endpoint
@app.get("/sync/{chat_id}/{max_msg_id}")
async def sync_channel(chat_id: int, max_msg_id: int):
    library = load_db()
    existing_ids = {item["id"] for item in library}
    added = 0

    for start_id in range(max_msg_id, 0, -100):
        batch_ids = list(range(start_id, max(start_id - 100, 0), -1))
        messages = await bot.get_messages(chat_id, batch_ids)
        for msg in messages:
            if msg and not msg.empty:
                info = extract_media_info(msg)
                if info and info["id"] not in existing_ids:
                    library.append(info)
                    existing_ids.add(info["id"])
                    added += 1

    save_db(library)
    return {"synced_new_items": added, "total_items": len(library)}

@app.get("/library")
async def get_library(media_type: str = None):
    data = load_db()
    if media_type in ("audio", "video"):
        return [item for item in data if item.get("type") == media_type]
    return data

@app.get("/stream/{chat_id}/{msg_id}")
async def stream_media(chat_id: int, msg_id: int, request: Request):
    msg = await bot.get_messages(chat_id, msg_id)
    media = msg.audio or msg.video or msg.document
    if not media:
        raise HTTPException(status_code=404, detail="Media not found")

    file_size = media.file_size
    file_name = getattr(media, "file_name", "") or ""
    mime_type = "video/mp4" if file_name.lower().endswith(".mkv") else (getattr(media, "mime_type", None) or "video/mp4")
    range_header = request.headers.get("range")

    start = 0
    end = file_size - 1
    status_code = 200

    if range_header:
        status_code = 206
        byte_range = range_header.replace("bytes=", "").split("-")
        start = int(byte_range[0]) if byte_range[0] else 0
        end = int(byte_range[1]) if len(byte_range) > 1 and byte_range[1] else file_size - 1

    chunk_size = 1024 * 1024
    offset_chunks = start // chunk_size
    skip_bytes = start % chunk_size
    bytes_to_send = end - start + 1

    async def file_sender():
        sent = 0
        first = True
        async for chunk in bot.stream_media(msg, offset=offset_chunks):
            if first:
                chunk = chunk[skip_bytes:]
                first = False
            if sent + len(chunk) > bytes_to_send:
                chunk = chunk[:bytes_to_send - sent]
            yield chunk
            sent += len(chunk)
            if sent >= bytes_to_send:
                break

    headers = {
        "Content-Type": mime_type,
        "Accept-Ranges": "bytes",
        "Content-Length": str(bytes_to_send),
    }
    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    return StreamingResponse(file_sender(), status_code=status_code, headers=headers)