# app.py
"""
YouTube Offline - Single-file Flask offline video library (PRO)

Features included:
- Scans ./videos for supported video files and stores metadata in SQLite
- Thumbnails (moviepy + ffmpeg) if available; fallback to video preview
- Range-based streaming for smooth seeking
- Search, pagination, sorting (newest / most viewed)
- Upload page (title, description, channel), background thumbnail generation
- Watch page with views increment, likes, history, save position (continue watching)
- Channels and local Subscriptions (subscriptions.json)
- Trending (based on history/views in last 24 hours)
- Watch History page UI + clear history
- Playback speed control, theater mode, theme toggle
- Download button (copies file to ./downloads)
- DB: youtube_offline.db
"""

import os
import json
import shutil
import sqlite3
import threading
from pathlib import Path
from datetime import datetime, timedelta
from typing import Iterator, Tuple

from flask import (
    Flask, g, render_template_string, request, redirect,
    url_for, jsonify, Response, abort, send_file
)
from werkzeug.utils import secure_filename

try:
    from moviepy.editor import VideoFileClip
    MOVIEPY_AVAILABLE = True
except Exception:
    MOVIEPY_AVAILABLE = False

# --- Configuration ---
BASE_DIR = Path(__file__).parent
VIDEO_DIR = BASE_DIR / "videos"
THUMB_DIR = BASE_DIR / "thumbs"
DB_PATH = BASE_DIR / "youtube_offline.db"
SUBS_FILE = BASE_DIR / "subscriptions.json"
DOWNLOADS_DIR = BASE_DIR / "downloads"
ALLOWED_EXT = {".mp4", ".mkv", ".webm", ".mov", ".avi"}
PAGE_SIZE = 12

app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 8 * 1024 * 1024 * 1024  # 8GB limit

# ensure folders
VIDEO_DIR.mkdir(exist_ok=True)
THUMB_DIR.mkdir(exist_ok=True)
DOWNLOADS_DIR.mkdir(exist_ok=True)
if not SUBS_FILE.exists():
    SUBS_FILE.write_text(json.dumps({"channels": []}))

# --- Database helpers ---
def get_db():
    db = getattr(g, "_database", None)
    if db is None:
        db = g._database = sqlite3.connect(str(DB_PATH), check_same_thread=False)
        db.row_factory = sqlite3.Row
    return db

def init_db():
    db = sqlite3.connect(str(DB_PATH))
    cur = db.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS videos (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        filename TEXT UNIQUE,
        title TEXT,
        description TEXT,
        channel TEXT,
        path TEXT,
        duration REAL,
        size INTEGER,
        created_at TEXT,
        views INTEGER DEFAULT 0,
        likes INTEGER DEFAULT 0
    )""")
    cur.execute("""
    CREATE TABLE IF NOT EXISTS history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        video_id INTEGER,
        watched_at TEXT,
        position REAL DEFAULT 0
    )""")
    db.commit()

    db.commit()
    db.close()

@app.teardown_appcontext
def close_db(exception):
    db = getattr(g, "_database", None)
    if db is not None:
        db.close()

# --- Utility DB functions ---
def insert_video_record(filename: str, path: str, size: int, created_at: str, title: str = "", description: str = "", channel: str = "", duration: float = 0.0) -> int:
    db = get_db()
    cur = db.cursor()
    cur.execute(
        "INSERT OR IGNORE INTO videos (filename, title, description, channel, path, duration, size, created_at) VALUES (?,?,?,?,?,?,?,?)",
        (filename, title or filename, description or "", channel or "Unknown", path, duration or 0, size, created_at)
    )
    db.commit()
    cur.execute("SELECT id FROM videos WHERE filename = ?", (filename,))
    row = cur.fetchone()
    return row['id'] if row else -1

def get_video(vid: int):
    db = get_db()
    return db.execute("SELECT * FROM videos WHERE id = ?", (vid,)).fetchone()

# --- Thumbnail & metadata extraction ---
def generate_thumbnail_and_duration(file_path: Path, vid_id: int):
    """Generate thumbnail and update duration if moviepy available."""
    try:
        if not MOVIEPY_AVAILABLE:
            return
        clip = VideoFileClip(str(file_path))
        duration = float(clip.duration or 0)
        thumb_path = THUMB_DIR / f"{vid_id}.jpg"
        t = 1 if duration < 3 else int(max(1, min(duration - 1, duration * 0.1)))
        clip.save_frame(str(thumb_path), t)
        clip.reader.close()
        if clip.audio:
            try:
                clip.audio.reader.close_proc()
            except Exception:
                pass
        db = get_db()
        cur = db.cursor()
        cur.execute("UPDATE videos SET duration = ? WHERE id = ?", (duration, vid_id))
        db.commit()
    except Exception as e:
        print("Thumb generation failed:", e)

def scan_and_index_videos():
    """Scan video dir for new files, create DB records and schedule thumbnail generation."""
    db = get_db()
    cur = db.cursor()
    for p in VIDEO_DIR.iterdir():
        if not p.is_file(): continue
        if p.suffix.lower() not in ALLOWED_EXT: continue
        filename = p.name
        cur.execute("SELECT id FROM videos WHERE filename = ?", (filename,))
        if cur.fetchone(): continue
        stat = p.stat()
        created_at = datetime.fromtimestamp(stat.st_mtime).isoformat()
        # Basic channel heuristic: folder name or prefix before '-'
        channel = "Unknown"
        if p.parent != VIDEO_DIR and p.parent.name:
            channel = p.parent.name
        elif "-" in filename:
            channel = filename.split("-")[0].strip()
        vid_id = insert_video_record(filename=filename, path=str(p), size=stat.st_size, created_at=created_at, channel=channel)
        if vid_id > 0:
            threading.Thread(target=generate_thumbnail_and_duration, args=(p, vid_id), daemon=True).start()
    # remove deleted
    cur.execute("SELECT id, path FROM videos")
    rows = cur.fetchall()
    for r in rows:
        if not Path(r['path']).exists():
            cur.execute("DELETE FROM videos WHERE id = ?", (r['id'],))
    db.commit()

# --- Range streaming helper ---
def parse_range_header(range_header: str, file_size: int) -> Tuple[int, int]:
    if not range_header or "=" not in range_header:
        return 0, file_size - 1
    units, ranges = range_header.split("=", 1)
    if units.strip() != "bytes":
        return 0, file_size - 1
    range_part = ranges.split(",")[0].strip()
    if "-" not in range_part:
        return 0, file_size - 1
    start_str, end_str = range_part.split("-", 1)
    start = int(start_str) if start_str.strip() != "" else 0
    end = int(end_str) if end_str.strip() != "" else file_size - 1
    start = max(0, start)
    end = min(end, file_size - 1)
    if start > end:
        start = 0
        end = file_size - 1
    return start, end

def stream_file_partial(path: Path, start: int, end: int, chunk_size: int = 8192) -> Iterator[bytes]:
    with open(path, "rb") as f:
        f.seek(start)
        remaining = end - start + 1
        while remaining > 0:
            read_size = min(chunk_size, remaining)
            chunk = f.read(read_size)
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk

# --- Subscriptions helpers ---
def load_subscriptions():
    try:
        return json.loads(SUBS_FILE.read_text())
    except Exception:
        return {"channels": []}

def save_subscriptions(data):
    SUBS_FILE.write_text(json.dumps(data))

def is_subscribed(channel_name: str) -> bool:
    s = load_subscriptions()
    return channel_name in s.get("channels", [])

def subscribe_channel(channel_name: str):
    s = load_subscriptions()
    if channel_name not in s.get("channels", []):
        s["channels"].append(channel_name)
        save_subscriptions(s)

def unsubscribe_channel(channel_name: str):
    s = load_subscriptions()
    if channel_name in s.get("channels", []):
        s["channels"].remove(channel_name)
        save_subscriptions(s)

# --- Basic UI templates (embedded) ---
BASE_CSS = """
<style>
:root{--bg:#0f1113;--card:#151718;--muted:#97a0a8;--accent:#ff3b3b;--accent2:#2b6cff;--radius:8px}
*{box-sizing:border-box} body{margin:0;background:var(--bg);color:#e6eef3;font-family:Inter,system-ui,Arial}
.header{display:flex;justify-content:space-between;align-items:center;padding:12px 20px;background:linear-gradient(180deg,#0e1012,#0b0c0d)}
.brand{font-weight:700}
.controls{display:flex;gap:8px;align-items:center}
.search{padding:8px 12px;border-radius:999px;border:1px solid #222;background:#0b0c0d;color:#e6eef3;min-width:260px}
.btn{background:var(--accent2);color:white;padding:8px 12px;border-radius:8px;text-decoration:none}
.container{padding:18px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(220px,1fr));gap:16px}
.card{background:var(--card);padding:10px;border-radius:var(--radius)}
.thumb{width:100%;height:130px;object-fit:cover;border-radius:6px;display:block;background:#000}
.meta{font-size:13px;color:var(--muted);margin-top:8px}
.title{font-weight:600;margin-top:6px;font-size:15px;color:#fff}
.small{font-size:13px;color:var(--muted)}
.footer{padding:16px;text-align:center;color:var(--muted);font-size:13px}
.player-wrap{max-width:980px;margin:10px auto}
.controls-row{display:flex;gap:8px;margin-top:10px;align-items:center}
.like-btn{background:transparent;border:1px solid #2b2b2b;padding:8px;border-radius:8px;color:#fff}
.toplinks{display:flex;gap:12px}
.badge{background:rgba(0,0,0,0.4);padding:4px 6px;border-radius:6px;color:var(--muted);font-size:12px}
</style>
"""

INDEX_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>YouTube Offline</title>{{ css|safe }}</head>
<body>
<div class="header">
  <div class="brand">YouTube Offline</div>
  <div class="controls toplinks">
    <form action="/" method="get" style="display:inline"><input class="search" name="q" placeholder="Search title or description..." value="{{ q|default('') }}"></form>
    <a class="btn" href="{{ url_for('upload_page') }}">Upload</a>
    <a class="btn" href="{{ url_for('trending') }}" style="background:#ff8c3b">Trending</a>
    <a class="btn" href="{{ url_for('history_page') }}" style="background:#444">History</a>
    <a class="btn" href="{{ url_for('subscriptions_page') }}" style="background:#2266aa">Subscriptions</a>
  </div>
</div>
<div class="container">
  <div style="display:flex;justify-content:space-between;align-items:center">
    <div class="small">Showing {{ total }} videos</div>
    <div class="small">Sort:
      <a href="{{ url_for('index', q=q, sort='new', page=page) }}" style="color:#fff;text-decoration:none;margin-left:6px">Newest</a> |
      <a href="{{ url_for('index', q=q, sort='views', page=page) }}" style="color:#fff;text-decoration:none;margin-left:6px">Most viewed</a>
    </div>
  </div>
  <div style="margin-top:12px" class="grid">
    {% for v in videos %}
      <div class="card">
        <a href="{{ url_for('watch', vid=v['id']) }}">
          {% if v['thumb_exists'] %}
            <img class="thumb" src="{{ url_for('thumbnail', vid=v['id']) }}" alt="thumb">
          {% else %}
            <video class="thumb" preload="metadata">
              <source src="{{ url_for('stream_video', filename=v['filename']) }}#t=0.1" type="video/mp4">
            </video>
          {% endif %}
        </a>
        <div style="display:flex;justify-content:space-between;align-items:center">
            <div>
              <div class="title">{{ v['title'] }}</div>
              <div class="meta">{{ v['channel'] }} • {{ v['size_mb'] }} MB • {{ v['duration_str'] }} • {{ v['views'] }} views</div>
            </div>
            <div class="badge">{{ v['category'] }}</div>
        </div>
      </div>
    {% endfor %}
  </div>

  <div style="margin-top:18px;display:flex;gap:8px;justify-content:center">
    {% if page>1 %}
      <a class="btn" href="{{ url_for('index', q=q, page=page-1, sort=sort) }}">Prev</a>
    {% endif %}
    {% if has_more %}
      <a class="btn" href="{{ url_for('index', q=q, page=page+1, sort=sort) }}">Next</a>
    {% endif %}
  </div>

  <div class="footer">YouTube Offline — local only</div>
</div>
</body></html>
"""

WATCH_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>{{ video['title'] }}</title>{{ css|safe }}</head>
<body>
<div class="header">
  <div class="brand"><a href="{{ url_for('index') }}" style="color:inherit;text-decoration:none">← YouTube Offline</a></div>
  <div class="controls">
    <a class="btn" href="{{ url_for('index') }}">Back</a>
  </div>
</div>
<div class="container">
  <div class="player-wrap">
    <video id="player" controls style="width:100%;max-height:70vh" preload="metadata">
      <source id="src" src="{{ url_for('stream_video', filename=video['filename']) }}" type="video/mp4">
      Your browser does not support video playback.
    </video>
    <div style="display:flex;justify-content:space-between;align-items:center;margin-top:10px">
      <div>
        <h2 style="margin:0">{{ video['title'] }}</h2>
        <div class="small">{{ video['channel'] }} • {{ video['size_mb'] }} MB • {{ video['duration_str'] }}</div>
      </div>
      <div style="display:flex;gap:8px;align-items:center">
        <button id="likeBtn" class="like-btn">Like (<span id="likeCount">{{ video['likes'] }}</span>)</button>
        <button id="downloadBtn" class="btn">Download</button>
      </div>
    </div>
    <div class="controls-row" style="margin-top:12px">
      <label class="small">Speed</label>
      <select id="speed">
        <option>0.25</option><option>0.5</option><option>0.75</option>
        <option selected>1</option><option>1.25</option><option>1.5</option><option>2</option>
      </select>
      <button id="theater" class="btn">Theater</button>
      <button id="themeToggle" class="btn">Theme</button>
      <div style="margin-left:auto" class="small">{{ video['views'] }} views</div>
    </div>
    <div style="margin-top:12px;color:#cfd8de">{{ video['description'] }}</div>
  </div>
</div>

<script>
const vidId = {{ video['id'] }};
const player = document.getElementById('player');
const likeBtn = document.getElementById('likeBtn');
const likeCount = document.getElementById('likeCount');
const speedSel = document.getElementById('speed');
const theater = document.getElementById('theater');
const themeToggle = document.getElementById('themeToggle');
const downloadBtn = document.getElementById('downloadBtn');

likeBtn.onclick = async () => {
  const r = await fetch("{{ url_for('like', vid=video['id']) }}", {method:'POST'});
  const j = await r.json();
  likeCount.innerText = j.likes;
};

speedSel.onchange = () => player.playbackRate = parseFloat(speedSel.value);

theater.onclick = () => {
  document.querySelector('.player-wrap').style.maxWidth = document.querySelector('.player-wrap').style.maxWidth === '100%' ? '980px' : '100%';
};

themeToggle.onclick = () => {
  const root = document.documentElement;
  if (root.style.getPropertyValue('--bg') === '#0f1113') {
    // light
    root.style.setProperty('--bg', '#fff');
    root.style.setProperty('--card', '#f3f3f3');
    root.style.setProperty('--muted', '#666');
    root.style.setProperty('--accent2', '#2b6cff');
    root.style.setProperty('--accent', '#e02b2b');
  } else {
    // dark
    root.style.setProperty('--bg', '#0f1113');
    root.style.setProperty('--card', '#151718');
    root.style.setProperty('--muted', '#97a0a8');
    root.style.setProperty('--accent2', '#2b6cff');
    root.style.setProperty('--accent', '#ff3b3b');
  }
};

// save position every 5 seconds
setInterval(() => {
  if (!player || player.paused) return;
  fetch("{{ url_for('save_position', vid=video['id']) }}", {
    method: 'POST',
    headers: {'Content-Type':'application/json'},
    body: JSON.stringify({position: player.currentTime})
  });
}, 5000);

// download button
downloadBtn.onclick = async () => {
  const r = await fetch("{{ url_for('download_video', vid=video['id']) }}");
  if (r.status === 200) {
    alert('Downloaded to downloads/ folder');
  } else {
    alert('Download failed');
  }
};
</script>
</body></html>
"""

UPLOAD_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>Upload — YouTube Offline</title>{{ css|safe }}</head>
<body>
<div class="header"><div class="brand">YouTube Offline — Upload</div><div class="controls"><a class="btn" href="{{ url_for('index') }}">Back</a></div></div>
<div class="container">
  <form method="post" enctype="multipart/form-data">
    <div style="display:flex;flex-direction:column;gap:10px;max-width:640px">
      <input type="file" name="video" required>
      <input type="text" name="title" placeholder="Title (optional)">
      <input type="text" name="channel" placeholder="Channel (optional)">
      <textarea name="desc" placeholder="Description (optional)" rows="4"></textarea>
      <button class="btn" type="submit">Upload</button>
    </div>
  </form>
  <div class="footer">Upload a video file. It will be saved to ./videos and indexed automatically.</div>
</div>
</body></html>
"""

TRENDING_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>Trending — YouTube Offline</title>{{ css|safe }}</head>
<body>
<div class="header"><div class="brand">YouTube Offline — Trending</div><div class="controls"><a class="btn" href="{{ url_for('index') }}">Home</a></div></div>
<div class="container">
  <h3>Trending (last 24 hours)</h3>
  <div class="grid">
    {% for v in videos %}
      <div class="card">
        <a href="{{ url_for('watch', vid=v['id']) }}">
          {% if v['thumb_exists'] %}
            <img class="thumb" src="{{ url_for('thumbnail', vid=v['id']) }}">
          {% else %}
            <video class="thumb" preload="metadata"><source src="{{ url_for('stream_video', filename=v['filename']) }}#t=0.1" type="video/mp4"></video>
          {% endif %}
        </a>
        <div class="title">{{ v['title'] }}</div>
        <div class="meta">{{ v['views_24h'] }} views (24h) • {{ v['channel'] }}</div>
      </div>
    {% endfor %}
  </div>
</div>
</body></html>
"""

HISTORY_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>History — YouTube Offline</title>{{ css|safe }}</head>
<body>
<div class="header"><div class="brand">YouTube Offline — History</div><div class="controls"><a class="btn" href="{{ url_for('index') }}">Home</a><a class="btn" id="clearBtn" href="#">Clear History</a></div></div>
<div class="container">
  <h3>Your watch history</h3>
  <div>
    {% for h in history %}
      <div style="padding:8px;border-radius:6px;background:#121212;margin-bottom:8px">
        <a style="color:#fff" href="{{ url_for('watch', vid=h['video_id']) }}">{{ h['title'] }}</a>
        <div class="small">{{ h['watched_at'] }} • pos: {{ h['position']|round(1) }}s</div>
      </div>
    {% endfor %}
  </div>
</div>
<script>
document.getElementById('clearBtn').onclick = async (e) => {
  e.preventDefault();
  if (!confirm('Clear history?')) return;
  const r = await fetch("{{ url_for('clear_history') }}", {method:'POST'});
  if (r.ok) location.reload();
};
</script>
</body></html>
"""

SUBS_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>Subscriptions — YouTube Offline</title>{{ css|safe }}</head>
<body>
<div class="header"><div class="brand">YouTube Offline — Subscriptions</div><div class="controls"><a class="btn" href="{{ url_for('index') }}">Home</a></div></div>
<div class="container">
  <h3>Subscribed Channels</h3>
  <div>
    {% for c in channels %}
      <div style="padding:8px;border-radius:6px;background:#121212;margin-bottom:8px;display:flex;justify-content:space-between;align-items:center">
        <div>{{ c }}</div>
        <div>
          <a class="btn" href="{{ url_for('channel_page', channel_name=c) }}">Open</a>
          <button class="btn" onclick="unsubscribe('{{ c }}')">Unsubscribe</button>
        </div>
      </div>
    {% endfor %}
  </div>
</div>
<script>
async function unsubscribe(name){
  if(!confirm('Unsubscribe '+name+'?')) return;
  await fetch("{{ url_for('unsubscribe') }}", {method:'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({channel:name})});
  location.reload();
}
</script>
</body></html>
"""

CHANNEL_HTML = """
<!doctype html>
<html><head><meta charset="utf-8"><title>Channel — {{ channel }}</title>{{ css|safe }}</head>
<body>
<div class="header"><div class="brand">{{ channel }}</div><div class="controls"><a class="btn" href="{{ url_for('index') }}">Home</a>
  {% if subscribed %}
    <button class="btn" onclick="unsubscribe()">Unsubscribe</button>
  {% else %}
    <button class="btn" onclick="subscribe()">Subscribe</button>
  {% endif %}
</div></div>
<div class="container">
  <h3>Channel: {{ channel }}</h3>
  <div class="grid">
    {% for v in videos %}
      <div class="card">
        <a href="{{ url_for('watch', vid=v['id']) }}">
          {% if v['thumb_exists'] %}<img class="thumb" src="{{ url_for('thumbnail', vid=v['id']) }}">{% else %}
          <video class="thumb"><source src="{{ url_for('stream_video', filename=v['filename']) }}#t=0.1" type="video/mp4"></video>{% endif %}
        </a>
        <div class="title">{{ v['title'] }}</div>
      </div>
    {% endfor %}
  </div>
</div>
<script>
function subscribe(){ fetch("{{ url_for('subscribe') }}", {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({channel:"{{ channel }}"})}).then(()=>location.reload()); }
function unsubscribe(){ fetch("{{ url_for('unsubscribe') }}", {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({channel:"{{ channel }}"})}).then(()=>location.reload()); }
</script>
</body></html>
"""

# --- Routes ---
@app.route("/")
def index():
    q = request.args.get("q", "").strip()
    sort = request.args.get("sort", "new")
    try:
        page = int(request.args.get("page", "1"))
        page = max(1, page)
    except ValueError:
        page = 1

    db = get_db()
    cur = db.cursor()
    base_sql = "SELECT * FROM videos"
    params = []
    if q:
        base_sql += " WHERE title LIKE ? OR description LIKE ? OR channel LIKE ?"
        like_q = f"%{q}%"
        params.extend([like_q, like_q, like_q])
    if sort == "views":
        base_sql += " ORDER BY views DESC, id DESC"
    else:
        base_sql += " ORDER BY id DESC"

    offset = (page - 1) * PAGE_SIZE
    cur.execute(f"{base_sql} LIMIT ? OFFSET ?", (*params, PAGE_SIZE + 1, offset))
    rows = cur.fetchall()
    videos = []
    for r in rows[:PAGE_SIZE]:
        vid = dict(r)
        vid['thumb_exists'] = (THUMB_DIR / f"{vid['id']}.jpg").exists()
        vid['size_mb'] = round(vid['size'] / (1024 * 1024), 1) if vid['size'] else 0
        d = vid.get('duration') or 0
        mins = int(d // 60)
        secs = int(d % 60)
        vid['duration_str'] = f"{mins}:{secs:02d}" if d else "—"
        vid['category'] = categorize(vid['filename'])
        videos.append(vid)

    has_more = len(rows) > PAGE_SIZE
    total = db.execute("SELECT COUNT(*) AS c FROM videos").fetchone()['c']
    return render_template_string(INDEX_HTML, videos=videos, q=q, sort=sort, page=page, has_more=has_more, total=total, css=BASE_CSS)

@app.route("/rescan")
def rescan():
    scan_and_index_videos()
    return redirect(url_for("index"))

@app.route("/thumb/<int:vid>")
def thumbnail(vid: int):
    p = THUMB_DIR / f"{vid}.jpg"
    if p.exists():
        return send_file(str(p))
    abort(404)

@app.route("/stream/<path:filename>")
def stream_video(filename: str):
    safe_name = secure_filename(filename)
    file_path = VIDEO_DIR / safe_name
    if not file_path.exists():
        return "Not found", 404
    file_size = file_path.stat().st_size
    range_header = request.headers.get("Range", None)
    if range_header:
        start, end = parse_range_header(range_header, file_size)
        chunk_len = end - start + 1
        resp = Response(stream_file_partial(file_path, start, end), status=206, mimetype="video/mp4")
        resp.headers.add("Content-Range", f"bytes {start}-{end}/{file_size}")
        resp.headers.add("Accept-Ranges", "bytes")
        resp.headers.add("Content-Length", str(chunk_len))
        return resp
    return send_file(str(file_path), conditional=True)

@app.route("/watch/<int:vid>")
def watch(vid: int):
    db = get_db()
    cur = db.cursor()
    cur.execute("SELECT * FROM videos WHERE id = ?", (vid,))
    r = cur.fetchone()
    if not r:
        return "Video not found", 404
    # increment views
    cur.execute("UPDATE videos SET views = views + 1 WHERE id = ?", (vid,))
    db.commit()
    # refresh
    cur.execute("SELECT * FROM videos WHERE id = ?", (vid,))
    video = dict(cur.fetchone())
    video['size_mb'] = round(video['size'] / (1024 * 1024), 1) if video['size'] else 0
    d = video.get('duration') or 0
    mins = int(d // 60)
    secs = int(d % 60)
    video['duration_str'] = f"{mins}:{secs:02d}" if d else "—"
    video['thumb_exists'] = (THUMB_DIR / f"{video['id']}.jpg").exists()
    return render_template_string(WATCH_HTML, video=video, css=BASE_CSS)

@app.route("/like/<int:vid>", methods=["POST"])
def like(vid: int):
    db = get_db()
    cur = db.cursor()
    cur.execute("UPDATE videos SET likes = likes + 1 WHERE id = ?", (vid,))
    db.commit()
    likes = db.execute("SELECT likes FROM videos WHERE id = ?", (vid,)).fetchone()['likes']
    return jsonify({"likes": likes})

@app.route("/save_position/<int:vid>", methods=["POST"])
def save_position(vid: int):
    data = request.get_json() or {}
    pos = float(data.get("position", 0))
    db = get_db()
    cur = db.cursor()
    cur.execute("INSERT INTO history (video_id, watched_at, position) VALUES (?,?,?)", (vid, datetime.now().isoformat(), pos))
    db.commit()
    return ("", 204)

@app.route("/download/<int:vid>")
def download_video(vid: int):
    v = get_video(vid)
    if not v:
        return "Not found", 404
    src = Path(v['path'])
    dest = DOWNLOADS_DIR / src.name
    try:
        shutil.copy2(src, dest)
        return send_file(str(dest), as_attachment=True)
    except Exception as e:
        print("Download error:", e)
        return ("", 500)

@app.route("/history")
def history_page():
    db = get_db()
    rows = db.execute("SELECT h.*, v.title FROM history h JOIN videos v ON v.id = h.video_id ORDER BY h.watched_at DESC LIMIT 200").fetchall()
    hist = []
    for r in rows:
        hist.append({"video_id": r['video_id'], "watched_at": r['watched_at'], "position": r['position'], "title": r['title']})
    return render_template_string(HISTORY_HTML, history=hist, css=BASE_CSS)

@app.route("/clear_history", methods=["POST"])
def clear_history():
    db = get_db()
    db.execute("DELETE FROM history")
    db.commit()
    return ("", 204)

@app.route("/trending")
def trending():
    db = get_db()
    since = (datetime.now() - timedelta(hours=24)).isoformat()
    rows = db.execute("""
        SELECT v.*, COALESCE(SUM(1),0) AS views_24h
        FROM videos v
        LEFT JOIN history h ON h.video_id = v.id AND h.watched_at >= ?
        GROUP BY v.id
        ORDER BY views_24h DESC, v.views DESC
        LIMIT 24
    """, (since,)).fetchall()
    videos = []
    for r in rows:
        vv = dict(r)
        vv['thumb_exists'] = (THUMB_DIR / f"{vv['id']}.jpg").exists()
        videos.append(vv)
    return render_template_string(TRENDING_HTML, videos=videos, css=BASE_CSS)

@app.route("/subscriptions")
def subscriptions_page():
    s = load_subscriptions()
    return render_template_string(SUBS_HTML, channels=s.get("channels", []), css=BASE_CSS)

@app.route("/subscribe", methods=["POST"])
def subscribe():
    data = request.get_json() or {}
    channel = data.get("channel")
    if not channel:
        return ("", 400)
    subscribe_channel(channel)
    return ("", 204)

@app.route("/unsubscribe", methods=["POST"])
def unsubscribe():
    data = request.get_json() or {}
    channel = data.get("channel")
    if not channel:
        return ("", 400)
    unsubscribe_channel(channel)
    return ("", 204)

@app.route("/channel/<path:channel_name>")
def channel_page(channel_name):
    db = get_db()
    cur = db.cursor()
    cur.execute("SELECT * FROM videos WHERE channel = ? ORDER BY id DESC", (channel_name,))
    rows = cur.fetchall()
    videos = []
    for r in rows:
        vv = dict(r)
        vv['thumb_exists'] = (THUMB_DIR / f"{vv['id']}.jpg").exists()
        videos.append(vv)
    subscribed = is_subscribed(channel_name)
    return render_template_string(CHANNEL_HTML, channel=channel_name, videos=videos, subscribed=subscribed, css=BASE_CSS)

@app.route("/upload", methods=["GET", "POST"])
def upload_page():
    if request.method == "GET":
        return render_template_string(UPLOAD_HTML, css=BASE_CSS)
    f = request.files.get("video")
    if not f:
        return "No file uploaded", 400
    filename = secure_filename(f.filename)
    if Path(filename).suffix.lower() not in ALLOWED_EXT:
        return "Invalid extension", 400
    dest = VIDEO_DIR / filename
    if dest.exists():
        base = dest.stem
        ext = dest.suffix
        i = 1
        while True:
            candidate = VIDEO_DIR / f"{base}_{i}{ext}"
            if not candidate.exists():
                dest = candidate
                break
            i += 1
    f.save(str(dest))
    stat = dest.stat()
    created_at = datetime.fromtimestamp(stat.st_mtime).isoformat()
    title = request.form.get("title") or dest.name
    desc = request.form.get("desc") or ""
    channel = request.form.get("channel") or "Unknown"
    vid_id = insert_video_record(filename=dest.name, path=str(dest), size=stat.st_size, created_at=created_at, title=title, description=desc, channel=channel)
    threading.Thread(target=generate_thumbnail_and_duration, args=(dest, vid_id), daemon=True).start()
    return redirect(url_for("watch", vid=vid_id))

# --- Helpers ---
def categorize(filename: str) -> str:
    name = filename.lower()
    if "short" in name or name.endswith(".mp4") and any(p in name for p in ["vertical", "portrait"]):
        return "Shorts"
    if any(x in name for x in ["movie", "film", "episode", "s01", "s02"]):
        return "Movies/Series"
    if any(x in name for x in ["music", "song", "mv"]):
        return "Music"
    if any(x in name for x in ["tutorial", "howto", "guide"]):
        return "Education"
    return "Other"

# --- Init & scan ---
if __name__ == "__main__":
    init_db()
    with app.app_context():
        scan_and_index_videos()
app.run(debug=False, host="0.0.0.0", port=5000)
