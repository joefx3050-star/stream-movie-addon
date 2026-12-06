"""
Stremio addon for your own Telegram channel.

- A bot (admin in your channel) indexes every video posted there.
- FastAPI serves the Stremio addon protocol (manifest / catalog / meta / stream).
- Files are streamed straight from Telegram (MTProto) with HTTP Range support,
  so big movies and seeking both work.
"""
import asyncio
import hmac
import os
import re
import sqlite3
from contextlib import asynccontextmanager
from urllib.parse import parse_qs

import uvicorn
from dotenv import load_dotenv
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, StreamingResponse
from pyrogram import Client, filters

load_dotenv()

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
CHANNEL_ID = int(os.environ["CHANNEL_ID"])  # e.g. -1001234567890
SECRET = os.environ["SECRET"]  # random string, becomes part of the addon URL
PUBLIC_URL = os.getenv("PUBLIC_URL", "").rstrip("/")  # e.g. https://myaddon.onrender.com
DB_PATH = os.getenv("DB_PATH", "movies.db")
PORT = int(os.getenv("PORT", "8000"))

CHUNK = 1024 * 1024  # Pyrogram streams in 1 MiB chunks
PAGE_SIZE = 100
VIDEO_EXT = (".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".ts")

# ---------------------------------------------------------------- database
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.execute(
    """CREATE TABLE IF NOT EXISTS movies (
        msg_id  INTEGER PRIMARY KEY,
        title   TEXT NOT NULL,
        caption TEXT,
        size    INTEGER,
        mime    TEXT,
        thumb   TEXT
    )"""
)
db.commit()

# ---------------------------------------------------------------- telegram
tg = Client(
    "bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)


def make_title(msg, media) -> str:
    if msg.caption:
        lines = msg.caption.strip().splitlines()
        if lines and lines[0].strip():
            return lines[0].strip()[:150]
    name = getattr(media, "file_name", None)
    if name:
        stem = os.path.splitext(name)[0]
        return re.sub(r"[._]+", " ", stem).strip() or name
    return f"Movie {msg.id}"


def index_message(msg) -> bool:
    """Save a video message to the DB. Returns True if it was a video."""
    media = msg.video or msg.document
    if not media:
        return False
    mime = media.mime_type or ""
    name = (getattr(media, "file_name", None) or "").lower()
    if not (mime.startswith("video/") or name.endswith(VIDEO_EXT)):
        return False
    if not mime.startswith("video/"):
        mime = "video/x-matroska" if name.endswith(".mkv") else "video/mp4"
    thumbs = getattr(media, "thumbs", None)
    thumb = thumbs[0].file_id if thumbs else None
    db.execute(
        "INSERT OR REPLACE INTO movies (msg_id, title, caption, size, mime, thumb) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (msg.id, make_title(msg, media), msg.caption or "", media.file_size or 0, mime, thumb),
    )
    db.commit()
    return True


MEDIA_FILTER = filters.chat(CHANNEL_ID) & (filters.video | filters.document)


@tg.on_message(MEDIA_FILTER)
@tg.on_edited_message(MEDIA_FILTER)
async def on_channel_post(_, msg):
    if index_message(msg):
        print(f"Indexed message {msg.id}")


# ---------------------------------------------------------------- web app
async def auto_sync():
    """Re-index the whole channel. Free hosts wipe the DB on restart, so this
    runs on every startup. Stops after 3 batches of 200 ids with no messages."""
    first, empty_batches, count = 1, 0, 0
    try:
        while empty_batches < 3:
            ids = list(range(first, first + 200))
            msgs = await tg.get_messages(CHANNEL_ID, ids)
            found = False
            for m in msgs:
                if m and not m.empty:
                    found = True
                    if index_message(m):
                        count += 1
            empty_batches = 0 if found else empty_batches + 1
            first += 200
    except Exception as e:
        print(f"Auto sync failed: {e}")
    print(f"Auto sync done: {count} movies indexed")


@asynccontextmanager
async def lifespan(_):
    await tg.start()
    try:
        chat = await tg.get_chat(CHANNEL_ID)
        print(f"Connected to channel: {chat.title}")
    except Exception as e:
        print(f"WARNING: cannot access channel {CHANNEL_ID}: {e}")
        print("Make sure the bot is an admin of the channel and CHANNEL_ID is correct.")
    sync_task = asyncio.create_task(auto_sync())
    yield
    sync_task.cancel()
    await tg.stop()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,  # Stremio needs CORS on every response
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length"],
)


def check_secret(secret: str):
    if not hmac.compare_digest(secret, SECRET):
        raise HTTPException(status_code=404)


router = APIRouter(prefix="/{secret}", dependencies=[Depends(check_secret)])


def root_url(request: Request, secret: str) -> str:
    base = PUBLIC_URL or str(request.base_url).rstrip("/")
    return f"{base}/{secret}"


def human_size(n: int) -> str:
    size = float(n or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def meta_of(row, root: str) -> dict:
    m = {"id": f"tg:{row['msg_id']}", "type": "movie", "name": row["title"]}
    if row["thumb"]:
        m["poster"] = f"{root}/poster/{row['msg_id']}"
        m["posterShape"] = "landscape"
    if row["caption"]:
        m["description"] = row["caption"]
    return m


@app.get("/")
async def health():
    return {"status": "ok"}


@router.get("/manifest.json")
async def manifest():
    return {
        "id": "community.telegram.channel",
        "version": "1.0.0",
        "name": "My Telegram Movies",
        "description": "Movies from my Telegram channel",
        "resources": ["catalog", "meta", "stream"],
        "types": ["movie"],
        "idPrefixes": ["tg:"],
        "catalogs": [
            {
                "type": "movie",
                "id": "telegram",
                "name": "Telegram Movies",
                "extra": [{"name": "search"}, {"name": "skip"}],
            }
        ],
    }


def catalog_rows(extra: str):
    q = parse_qs(extra or "")
    try:
        skip = int(q.get("skip", ["0"])[0] or 0)
    except ValueError:
        skip = 0
    search = q.get("search", [""])[0].strip()
    if search:
        return db.execute(
            "SELECT * FROM movies WHERE title LIKE ? ORDER BY msg_id DESC LIMIT ? OFFSET ?",
            (f"%{search}%", PAGE_SIZE, skip),
        ).fetchall()
    return db.execute(
        "SELECT * FROM movies ORDER BY msg_id DESC LIMIT ? OFFSET ?", (PAGE_SIZE, skip)
    ).fetchall()


@router.get("/catalog/{mtype}/{cat_id}.json")
async def catalog(request: Request, secret: str, mtype: str, cat_id: str):
    root = root_url(request, secret)
    return {"metas": [meta_of(r, root) for r in catalog_rows("")]}


@router.get("/catalog/{mtype}/{cat_id}/{extra}.json")
async def catalog_extra(request: Request, secret: str, mtype: str, cat_id: str, extra: str):
    root = root_url(request, secret)
    return {"metas": [meta_of(r, root) for r in catalog_rows(extra)]}


def get_row(item_id: str):
    if not item_id.startswith("tg:"):
        return None
    try:
        msg_id = int(item_id[3:])
    except ValueError:
        return None
    return db.execute("SELECT * FROM movies WHERE msg_id = ?", (msg_id,)).fetchone()


@router.get("/meta/{mtype}/{item_id}.json")
async def meta(request: Request, secret: str, mtype: str, item_id: str):
    row = get_row(item_id)
    if not row:
        return {"meta": {}}
    return {"meta": meta_of(row, root_url(request, secret))}


@router.get("/stream/{mtype}/{item_id}.json")
async def stream(request: Request, secret: str, mtype: str, item_id: str):
    row = get_row(item_id)
    if not row:
        return {"streams": []}
    root = root_url(request, secret)
    return {
        "streams": [
            {
                "name": "Telegram",
                "title": f"{row['title']}\n{human_size(row['size'])}",
                "url": f"{root}/file/{row['msg_id']}",
                "behaviorHints": {"notWebReady": row["mime"] != "video/mp4"},
            }
        ]
    }


@router.get("/poster/{msg_id}")
async def poster(msg_id: int):
    row = db.execute("SELECT thumb FROM movies WHERE msg_id = ?", (msg_id,)).fetchone()
    if not row or not row["thumb"]:
        raise HTTPException(status_code=404)
    try:
        data = await tg.download_media(row["thumb"], in_memory=True)
    except Exception:
        raise HTTPException(status_code=404)
    return Response(
        data.getvalue(),
        media_type="image/jpeg",
        headers={"Cache-Control": "public, max-age=86400"},
    )


async def media_iter(msg, start: int, end: int):
    """Yield bytes [start, end] (inclusive) of the Telegram file."""
    first_chunk = start // CHUNK
    last_chunk = end // CHUNK
    skip = start - first_chunk * CHUNK
    remaining = end - start + 1
    async for chunk in tg.stream_media(
        msg, offset=first_chunk, limit=last_chunk - first_chunk + 1
    ):
        if skip:
            chunk = chunk[skip:]
            skip = 0
        if len(chunk) > remaining:
            chunk = chunk[:remaining]
        remaining -= len(chunk)
        yield chunk
        if remaining <= 0:
            break


@router.api_route("/file/{msg_id}", methods=["GET", "HEAD"])
async def file(request: Request, msg_id: int):
    row = db.execute("SELECT * FROM movies WHERE msg_id = ?", (msg_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404)
    size = row["size"]
    if not size:
        raise HTTPException(status_code=404)

    start, end, status = 0, size - 1, 200
    range_header = request.headers.get("range")
    if range_header:
        m = re.match(r"bytes=(\d*)-(\d*)", range_header)
        if m:
            s, e = m.groups()
            if s == "" and e != "":  # suffix range: last N bytes
                start = max(size - int(e), 0)
            else:
                start = int(s) if s else 0
                end = int(e) if e else size - 1
            end = min(end, size - 1)
            if start > end:
                return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})
            status = 206

    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
        "Cache-Control": "no-store",
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"

    if request.method == "HEAD":
        return Response(status_code=status, headers=headers, media_type=row["mime"])

    msg = await tg.get_messages(CHANNEL_ID, msg_id)
    if not msg or msg.empty:
        raise HTTPException(status_code=404)
    return StreamingResponse(
        media_iter(msg, start, end),
        status_code=status,
        headers=headers,
        media_type=row["mime"],
    )


@router.get("/sync")
async def sync(upto: int):
    """Index old messages: /SECRET/sync?upto=<number of the latest message in the channel>."""
    count = 0
    for first in range(1, upto + 1, 200):
        ids = list(range(first, min(first + 200, upto + 1)))
        msgs = await tg.get_messages(CHANNEL_ID, ids)
        for m in msgs:
            if m and not m.empty and index_message(m):
                count += 1
    return {"indexed": count}


app.include_router(router)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
