from flask import Flask, request, Response, redirect
from datetime import datetime, timedelta
import os, time, threading, json, queue, random, re, csv
from pathlib import Path
from werkzeug.middleware.proxy_fix import ProxyFix
from urllib import request as urlrequest
from urllib.error import URLError, HTTPError

# ===================== Flask app =====================
app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

FORCE_HTTPS = os.getenv("FORCE_HTTPS", "1") == "1"

@app.before_request
def force_https():
    if FORCE_HTTPS:
        proto = request.headers.get("X-Forwarded-Proto", request.scheme)
        if proto != "https":
            return redirect(request.url.replace("http://", "https://", 1), code=301)

# ===================== Input CSV files =====================
FILES = [
    "programs_Disc.csv",
    "programs_BBC.csv",
    "programs_NatGeo.csv",
]

def channel_name_from_file(filename: str) -> str:
    mapping = {
        "programs_Disc.csv": "Discovery Channel",
        "programs_BBC.csv": "BBC Earth",
        "programs_NatGeo.csv": "National Geographic",
    }
    return mapping.get(filename, filename)

# ===================== CSV parser =====================
def parse_programs(file_path: str) -> list[dict]:
    programs = []
    with open(file_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            programs.append({k.strip(): (v.strip() if isinstance(v, str) else v)
                             for k, v in row.items()})
    return programs

def as_dt(date_str, hm_str):
    try:
        d = datetime.strptime(date_str, "%d.%m.%Y").date()
        t = datetime.strptime(hm_str, "%H:%M").time()
        return datetime.combine(d, t)
    except Exception:
        return None

def csfd_id_from_record(rec):
    cid = (rec.get("csfd_id") or "").strip()
    if not cid:
        href = (rec.get("csfd_href") or "")
        m = re.search(r"/film/(\d+)", href)
        if m:
            cid = m.group(1)
    return cid

# ===================== State =====================
now_playing = []
latest_viewers = []

_viewer_state = {}
_viewer_state_ts = {}

# ===================== Program selection =====================
def get_current_or_next():
    now = datetime.now()
    today = now.date()
    yesterday = today - timedelta(days=1)

    result = []

    for f in FILES:
        if not Path(f).exists():
            continue

        best_current = None
        best_next = None
        best_next_start = None

        for p in parse_programs(f):
            d = p.get("Date")
            st = p.get("Start Time")
            et = p.get("End Time")

            start_dt = as_dt(d, st)
            end_dt = as_dt(d, et)

            if not start_dt or not end_dt:
                continue

            if start_dt.date() not in (today, yesterday):
                continue

            if end_dt <= start_dt:
                end_dt += timedelta(days=1)

            if start_dt <= now < end_dt:
                best_current = p
                best_current["_start"] = start_dt
            elif start_dt > now:
                if best_next_start is None or start_dt < best_next_start:
                    best_next = p
                    best_next_start = start_dt

        chosen = best_current or best_next
        if chosen:
            result.append({
                "channel": channel_name_from_file(f),
                "title": chosen.get("Title", ""),
                "start": chosen.get("Start Time", ""),
                "date": now.strftime("%d.%m.%Y"),
                "csfd_id": csfd_id_from_record(chosen),
            })

    return result

# ===================== Viewer generator =====================
CONFIG = {
    "INTERVAL": 15,
    "MIN": 2000,
    "MAX": 5000,
    "ALPHA": 0.35,
}

HOUR_FACTORS = [
    (20, 22, 1.85),
    (18, 20, 1.55),
    (22, 24, 1.30),
    (8, 18, 1.15),
    (0, 6, 0.7),
]

def hour_factor(h):
    for lo, hi, f in HOUR_FACTORS:
        if lo <= h < hi:
            return f
    return 1.0

def generate_viewers(now):
    out = []
    for f in FILES:
        ch = channel_name_from_file(f)
        base = random.randint(CONFIG["MIN"], CONFIG["MAX"])
        target = min(CONFIG["MAX"], max(CONFIG["MIN"], base * hour_factor(now.hour)))

        prev = _viewer_state.get(ch, target)
        ema = CONFIG["ALPHA"] * target + (1 - CONFIG["ALPHA"]) * prev

        _viewer_state[ch] = ema
        _viewer_state_ts[ch] = now

        out.append({"channel": ch, "viewers": str(int(round(ema)))})
    return out

# ===================== SSE =====================
_sse_clients = set()
_sse_lock = threading.Lock()

def broadcast(payload):
    msg = json.dumps(payload, ensure_ascii=False)
    with _sse_lock:
        for q in list(_sse_clients):
            try:
                q.put_nowait(msg)
            except Exception:
                _sse_clients.discard(q)

@app.get("/subscribe")
def subscribe():
    q = queue.Queue(maxsize=10)
    with _sse_lock:
        _sse_clients.add(q)

    def stream():
        yield f"data: {json.dumps(latest_viewers)}\n\n"
        while True:
            yield f"data: {q.get()}\n\n"

    return Response(stream(), mimetype="text/event-stream")

# ===================== APIs =====================
@app.get("/viewers")
def viewers():
    return Response(json.dumps(latest_viewers, indent=2),
                    mimetype="application/json")

@app.get("/now-playing")
def now_playing_api():
    return Response(json.dumps(now_playing, indent=2),
                    mimetype="application/json")

@app.get("/health")
def health():
    return {"status": "ok"}

# ===================== Background loops =====================
def loop_programs():
    global now_playing
    while True:
        now_playing = get_current_or_next()
        time.sleep(30)

def loop_viewers():
    global latest_viewers
    while True:
        now = datetime.now()
        latest_viewers = generate_viewers(now)
        broadcast(latest_viewers)
        time.sleep(CONFIG["INTERVAL"])

_started = False
_lock = threading.Lock()

def start_background_threads():
    global _started
    with _lock:
        if _started:
            return
        _started = True

        threading.Thread(target=loop_programs, daemon=True).start()
        threading.Thread(target=loop_viewers, daemon=True).start()

start_background_threads()
