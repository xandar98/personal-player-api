import os
import json
import asyncio
import mimetypes
from pathlib import Path
from typing import Dict, Any, Optional

from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, FileResponse, JSONResponse
from pyrogram import Client, filters
from pyrogram.types import Message

API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
SESSION_STRING = os.environ.get("SESSION_STRING", "")
DEFAULT_CHANNEL = int(os.environ.get("CHANNEL_ID", "-1005808978856"))

DB_FILE = Path("media_library.json")
CACHE_DIR = Path("/tmp/remux_cache")
CACHE_DIR.mkdir(parents=True, exist_ok=True)

VIDEO_EXTS = (".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v", ".flv", ".ts", ".3gp")
AUDIO_EXTS = (".mp3", ".flac", ".m4a", ".aac", ".ogg", ".wav", ".opus", ".wma")
REMUX_EXTS = (".mkv", ".avi", ".flv", ".ts")

app = FastAPI(title="Personal Player Stream API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length", "Content-Type"],
)

tg: Optional[Client] = None
library_store: Dict[str, Dict[str, Any]] = {}
remux_locks: Dict[str, asyncio.Lock] = {}


def get_ffmpeg_path() -> Optional[str]:
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def load_db():
    global library_store
    if DB_FILE.exists():
        try:
            library_store = json.loads(DB_FILE.read_text(encoding="utf-8"))
        except Exception:
            library_store = {}


def save_db():
    try:
        DB_FILE.write_text(json.dumps(library_store, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def parse_media_message(msg: Message) -> Optional[Dict[str, Any]]:
    if not msg or getattr(msg, "empty", False) or not msg.chat:
        return None

    media_type = None
    title = None
    artist = ""
    file_name = ""
    size = 0
    mime_type = ""

    if msg.video:
        media_type = "video"
        file_name = msg.video.file_name or f"video_{msg.id}.mp4"
        title = (msg.caption or file_name).splitlines()[0].strip()
        size = msg.video.file_size or 0
        mime_type = msg.video.mime_type or "video/mp4"

    elif msg.audio:
        media_type = "audio"
        file_name = msg.audio.file_name or f"audio_{msg.id}.mp3"
        title = msg.audio.title or (msg.caption or file_name).splitlines()[0].strip()
        artist = msg.audio.performer or ""
        size = msg.audio.file_size or 0
        mime_type = msg.audio.mime_type or "audio/mpeg"

    elif msg.document:
        doc = msg.document
        file_name = doc.file_name or ""
        lower_name = file_name.lower()
        doc_mime = (doc.mime_type or "").lower()

        if lower_name.endswith(VIDEO_EXTS) or doc_mime.startswith("video/"):
            media_type = "video"
            title = (msg.caption or file_name or f"Video_{msg.id}").splitlines()[0].strip()
            size = doc.file_size or 0
            mime_type = "video/x-matroska" if lower_name.endswith(".mkv") else (doc.mime_type or "video/mp4")
        elif lower_name.endswith(AUDIO_EXTS) or doc_mime.startswith("audio/"):
            media_type = "audio"
            title = (msg.caption or file_name or f"Audio_{msg.id}").splitlines()[0].strip()
            size = doc.file_size or 0
            mime_type = doc.mime_type or "audio/mpeg"

    if not media_type:
        return None

    item_id = f"{msg.chat.id}_{msg.id}"
    return {
        "id": item_id,
        "chat_id": msg.chat.id,
        "msg_id": msg.id,
        "title": title,
        "artist": artist,
        "file_name": file_name,
        "type": media_type,
        "size": size,
        "mime_type": mime_type,
    }


async def scan_channel_with_bot(chat_id: int, max_msg_id: int = 1000) -> int:
    if not tg:
        return 0
    added = 0
    for start_id in range(1, max_msg_id + 1, 200):
        batch_ids = list(range(start_id, min(start_id + 200, max_msg_id + 1)))
        try:
            msgs = await tg.get_messages(chat_id, batch_ids)
            if not isinstance(msgs, list):
                msgs = [msgs]
            empty_streak = 0
            for m in msgs:
                if not m or getattr(m, "empty", False):
                    empty_streak += 1
                    continue
                empty_streak = 0
                item = parse_media_message(m)
                if item:
                    library_store[item["id"]] = item
                    added += 1
            if empty_streak >= 195 and start_id > 200:
                break
        except Exception:
            break
    save_db()
    return added


@app.on_event("startup")
async def startup_event():
    global tg
    load_db()
    if SESSION_STRING:
        tg = Client("personal_player_session", api_id=API_ID, api_hash=API_HASH, session_string=SESSION_STRING, in_memory=True)
    else:
        tg = Client("personal_player_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, in_memory=True)

    @tg.on_message(filters.video | filters.audio | filters.document)
    async def on_new_media(_, msg: Message):
        item = parse_media_message(msg)
        if item:
            library_store[item["id"]] = item
            save_db()

    await tg.start()
    if DEFAULT_CHANNEL:
        asyncio.create_task(scan_channel_with_bot(DEFAULT_CHANNEL, 1000))


@app.on_event("shutdown")
async def shutdown_event():
    if tg:
        await tg.stop()


@app.get("/")
async def root():
    return {
        "status": "online",
        "indexed_items": len(library_store),
        "ffmpeg_installed": bool(get_ffmpeg_path()),
    }


@app.get("/library")
async def get_library():
    if not library_store and DEFAULT_CHANNEL:
        await scan_channel_with_bot(DEFAULT_CHANNEL, 1000)
    items = list(library_store.values())
    items.sort(key=lambda x: x["msg_id"], reverse=True)
    return JSONResponse(items)


@app.get("/sync/{chat_id}/{limit}")
async def sync_channel(chat_id: int, limit: int = 1000):
    added = await scan_channel_with_bot(chat_id, max(limit, 1000))
    return {"ok": True, "synced": added, "total": len(library_store)}


async def ensure_ios_mp4(msg: Message, key: str) -> Path:
    """Converts 10-bit anime MKVs into iOS Safari-compatible 8-bit H.264 MP4 with HTTP 206 Range support."""
    out_mp4 = CACHE_DIR / f"{key}.mp4"
    if out_mp4.exists() and out_mp4.stat().st_size > 10000:
        return out_mp4

    lock = remux_locks.setdefault(key, asyncio.Lock())
    async with lock:
        if out_mp4.exists() and out_mp4.stat().st_size > 10000:
            return out_mp4

        existing = sorted(CACHE_DIR.glob("*.mp4"), key=lambda p: p.stat().st_mtime)
        while len(existing) >= 2:
            try:
                existing.pop(0).unlink(missing_ok=True)
            except Exception:
                break

        ffmpeg_bin = get_ffmpeg_path()
        if not ffmpeg_bin:
            raise HTTPException(status_code=500, detail="ffmpeg missing on server")

        raw_mkv = CACHE_DIR / f"{key}.mkv"
        tmp_mp4 = CACHE_DIR / f"{key}_tmp.mp4"

        await tg.download_media(msg, file_name=str(raw_mkv))

        # Step A: Try fast stream-copy remux first (takes ~2s)
        cmd_copy = [
            ffmpeg_bin, "-y", "-hide_banner", "-loglevel", "error",
            "-i", str(raw_mkv),
            "-map", "0:v:0", "-map", "0:a:0?",
            "-c:v", "copy",
            "-c:a", "aac", "-b:a", "128k", "-ac", "2",
            "-movflags", "+faststart",
            str(tmp_mp4),
        ]
        proc = await asyncio.create_subprocess_exec(*cmd_copy)
        await proc.wait()

        # Step B: If copy failed or anime is 10-bit (not supported on iOS), transcode lightweight 8-bit H.264
        if not tmp_mp4.exists() or tmp_mp4.stat().st_size < 10000:
            cmd_tc = [
                ffmpeg_bin, "-y", "-hide_banner", "-loglevel", "error",
                "-i", str(raw_mkv),
                "-map", "0:v:0", "-map", "0:a:0?",
                "-vf", "scale=-2:480",
                "-c:v", "libx264", "-preset", "ultrafast", "-crf", "26",
                "-pix_fmt", "yuv420p", "-profile:v", "main",
                "-c:a", "aac", "-b:a", "128k", "-ac", "2",
                "-movflags", "+faststart",
                str(tmp_mp4),
            ]
            proc2 = await asyncio.create_subprocess_exec(*cmd_tc)
            await proc2.wait()

        raw_mkv.unlink(missing_ok=True)
        if not tmp_mp4.exists() or tmp_mp4.stat().st_size < 10000:
            raise HTTPException(status_code=500, detail="MKV conversion failed")

        tmp_mp4.rename(out_mp4)
        return out_mp4


@app.get("/stream/{chat_id}/{msg_id}")
async def stream_media(chat_id: int, msg_id: int, request: Request):
    if not tg:
        raise HTTPException(status_code=503, detail="Telegram client starting up")
    msg = await tg.get_messages(chat_id, msg_id)
    item = parse_media_message(msg)
    if not item:
        raise HTTPException(status_code=404, detail="Media message not found")

    lower_name = (item["file_name"] or "").lower()

    if lower_name.endswith(REMUX_EXTS):
        mp4_path = await ensure_ios_mp4(msg, f"{abs(chat_id)}_{msg_id}")
        return FileResponse(
            path=str(mp4_path),
            media_type="video/mp4",
            filename=Path(item["file_name"] or "video.mp4").with_suffix(".mp4").name,
        )

    file_size = item["size"]
    mime_type = item["mime_type"] or mimetypes.guess_type(item["file_name"])[0] or "video/mp4"

    range_header = request.headers.get("range")
    start = 0
    end = file_size - 1

    if range_header:
        range_val = range_header.strip().replace("bytes=", "")
        parts = range_val.split("-")
        if parts[0]:
            start = int(parts[0])
        if len(parts) > 1 and parts[1]:
            end = int(parts[1])
        end = min(end, file_size - 1)
        if start > end or start >= file_size:
            raise HTTPException(status_code=416, detail="Requested range not satisfiable")

    content_length = (end - start) + 1
    chunk_size = 1024 * 1024
    first_chunk = start // chunk_size
    first_offset = start % chunk_size
    last_chunk = end // chunk_size

    async def byte_generator():
        bytes_sent = 0
        current_chunk_idx = first_chunk
        async for chunk in tg.stream_media(msg, offset=first_chunk, limit=(last_chunk - first_chunk + 1)):
            if current_chunk_idx == first_chunk and first_offset > 0:
                chunk = chunk[first_offset:]
            remaining = content_length - bytes_sent
            if len(chunk) > remaining:
                chunk = chunk[:remaining]
            if not chunk:
                break
            bytes_sent += len(chunk)
            current_chunk_idx += 1
            yield chunk
            if bytes_sent >= content_length:
                break

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(content_length),
        "Content-Type": mime_type,
        "Content-Disposition": f'inline; filename="{item["file_name"] or item["title"]}"',
    }

    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        return StreamingResponse(byte_generator(), status_code=206, headers=headers, media_type=mime_type)

    return StreamingResponse(byte_generator(), status_code=200, headers=headers, media_type=mime_type)


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 10000))
    uvicorn.run("main:app", host="0.0.0.0", port=port)