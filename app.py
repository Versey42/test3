import uuid
import threading
import time
import sqlite3
from datetime import datetime
from urllib import request, parse

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

app = FastAPI()

# ─────────────────────────────────────────────
# DATABASE
# ─────────────────────────────────────────────
conn = sqlite3.connect("data.db", check_same_thread=False)
cur = conn.cursor()

cur.execute("""
CREATE TABLE IF NOT EXISTS users(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT UNIQUE,
    password TEXT
)
""")

cur.execute("""
CREATE TABLE IF NOT EXISTS jobs(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT,
    run_at TEXT,
    payload TEXT
)
""")

conn.commit()

# ─────────────────────────────────────────────
# GLOBALS
# ─────────────────────────────────────────────
connections = {}
running_jobs = {}

# ─────────────────────────────────────────────
# MODELS
# ─────────────────────────────────────────────
class User(BaseModel):
    username: str
    password: str

class EventRequest(BaseModel):
    app_token: str
    event_token: str
    device_id: str
    is_ios: bool = True
    use_s2s: bool = False

class ScheduleRequest(EventRequest):
    run_at: str
    username: str

# ─────────────────────────────────────────────
# LOG SYSTEM
# ─────────────────────────────────────────────
async def send_log(username, msg, level="info"):
    if username in connections:
        for ws in connections[username]:
            await ws.send_json({
                "time": datetime.utcnow().strftime("%H:%M:%S"),
                "msg": msg,
                "level": level
            })

# ─────────────────────────────────────────────
# CORE REQUEST
# ─────────────────────────────────────────────
def send_single(data):
    url = "https://app.adjust.com/event"

    payload = {
        "app_token": data["app_token"],
        "event_token": data["event_token"],
    }

    if data["is_ios"]:
        payload["idfa"] = data["device_id"]
    else:
        payload["gps_adid"] = data["device_id"]

    if data["use_s2s"]:
        payload["s2s"] = "1"

    encoded = parse.urlencode(payload).encode()
    req = request.Request(url, data=encoded)

    with request.urlopen(req) as resp:
        return resp.getcode()

# ─────────────────────────────────────────────
# JOB WORKER
# ─────────────────────────────────────────────
def job_worker(job_id, username, run_at, payload):
    while True:
        if (run_at - datetime.utcnow()).total_seconds() <= 0:
            break
        time.sleep(1)

    try:
        status = send_single(payload)
        import asyncio
        asyncio.run(send_log(username, f"Job {job_id} → {status}", "success"))
    except Exception as e:
        import asyncio
        asyncio.run(send_log(username, f"Job {job_id} error → {e}", "error"))

    cur.execute("DELETE FROM jobs WHERE id=?", (job_id,))
    conn.commit()

# ─────────────────────────────────────────────
# LOAD JOBS ON STARTUP
# ─────────────────────────────────────────────
def load_jobs():
    cur.execute("SELECT id, username, run_at, payload FROM jobs")
    rows = cur.fetchall()

    for job_id, username, run_at, payload in rows:
        run_at_dt = datetime.fromisoformat(run_at)
        payload_dict = eval(payload)

        threading.Thread(
            target=job_worker,
            args=(job_id, username, run_at_dt, payload_dict),
            daemon=True
        ).start()

load_jobs()

# ─────────────────────────────────────────────
# AUTH
# ─────────────────────────────────────────────
@app.post("/signup")
def signup(user: User):
    try:
        cur.execute("INSERT INTO users(username,password) VALUES (?,?)",
                    (user.username, user.password))
        conn.commit()
        return {"status": "created"}
    except:
        raise HTTPException(400, "User exists")

@app.post("/login")
def login(user: User):
    cur.execute("SELECT * FROM users WHERE username=? AND password=?",
                (user.username, user.password))
    if cur.fetchone():
        return {"status": "ok"}
    raise HTTPException(401, "Invalid login")

# ─────────────────────────────────────────────
# API
# ─────────────────────────────────────────────
@app.post("/send-now")
def send_now(req: EventRequest):
    try:
        status = send_single(req.dict())
        return {"status": status}
    except Exception as e:
        raise HTTPException(500, str(e))

@app.post("/schedule")
def schedule(req: ScheduleRequest):
    run_at = datetime.fromisoformat(req.run_at)

    payload = req.dict()
    username = payload.pop("username")
    payload.pop("run_at")

    cur.execute(
        "INSERT INTO jobs(username,run_at,payload) VALUES (?,?,?)",
        (username, req.run_at, str(payload))
    )
    conn.commit()

    job_id = cur.lastrowid

    threading.Thread(
        target=job_worker,
        args=(job_id, username, run_at, payload),
        daemon=True
    ).start()

    return {"job_id": job_id}

@app.get("/jobs/{username}")
def get_jobs(username: str):
    cur.execute("SELECT id, run_at FROM jobs WHERE username=?", (username,))
    return cur.fetchall()

# ─────────────────────────────────────────────
# WEBSOCKET
# ─────────────────────────────────────────────
@app.websocket("/ws/{username}")
async def ws(ws: WebSocket, username: str):
    await ws.accept()

    if username not in connections:
        connections[username] = []

    connections[username].append(ws)

    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        connections[username].remove(ws)

# ─────────────────────────────────────────────
# UI
# ─────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
def ui():
    return """
<!DOCTYPE html>
<html>
<body style="background:black;color:white;font-family:monospace">

<h2>Login / Signup</h2>

<input id="user" placeholder="username">
<input id="pass" placeholder="password">
<button onclick="signup()">Signup</button>
<button onclick="login()">Login</button>

<div id="appUI" style="display:none">

<h3>Schedule</h3>
<input id="app" placeholder="App token">
<input id="event" placeholder="Event token">
<input id="device" placeholder="Device">

<input id="time" type="datetime-local">
<button onclick="schedule()">Schedule</button>

<pre id="log"></pre>

</div>

<script>
let username="";

function signup(){
    fetch('/signup',{
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body:JSON.stringify({username:user.value,password:pass.value})
    });
}

function login(){
    fetch('/login',{
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body:JSON.stringify({username:user.value,password:pass.value})
    }).then(()=>{
        username=user.value;
        appUI.style.display="block";
        connectWS();
    });
}

function schedule(){
    fetch('/schedule',{
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body:JSON.stringify({
            username,
            app_token: app.value,
            event_token: event.value,
            device_id: device.value,
            is_ios:true,
            use_s2s:false,
            run_at: new Date(time.value).toISOString()
        })
    });
}

function connectWS(){
    const ws = new WebSocket(
        (location.protocol==='https:'?'wss://':'ws://') + location.host + '/ws/'+username
    );

    ws.onmessage = (e)=>{
        const log = JSON.parse(e.data);
        const div = document.createElement("div");
        div.textContent = `[${log.time}] ${log.msg}`;
        log.appendChild(div);
    };
}
</script>

</body>
</html>
"""
