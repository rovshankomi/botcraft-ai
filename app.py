import csv
import datetime
import hashlib
import io
import os
import secrets
import smtplib
import sqlite3
import subprocess
import uuid
from contextlib import asynccontextmanager
from email.message import EmailMessage
from typing import Optional

import edge_tts
import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from bot_engine import BotRunnerManager, generate_bot_reply

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))
DB_PATH = os.path.join(BASE_DIR, "botcraft.db")
STATIC_DIR = os.path.join(BASE_DIR, "static")
AUDIO_DIR = os.path.join(STATIC_DIR, "audio")
os.makedirs(AUDIO_DIR, exist_ok=True)

runner = BotRunnerManager(DB_PATH)


def hash_password(password: str, salt: str | None = None) -> str:
    s = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), s.encode("utf-8"), 100_000)
    return f"{s}${dk.hex()}"


def verify_password(password: str, stored: str) -> bool:
    if "$" not in stored:
        return False
    s, _ = stored.split("$", 1)
    return secrets.compare_digest(hash_password(password, s), stored)


def init_db() -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT UNIQUE NOT NULL,
            full_name TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            plan TEXT NOT NULL DEFAULT 'free',
            plan_expires_at TEXT NOT NULL DEFAULT '',
            email_verified INTEGER NOT NULL DEFAULT 0,
            verify_code TEXT NOT NULL DEFAULT '',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            user_id INTEGER NOT NULL,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL DEFAULT 1,
            name TEXT NOT NULL,
            template TEXT NOT NULL,
            welcome_msg TEXT NOT NULL,
            faq_rules TEXT NOT NULL DEFAULT '',
            menu_buttons TEXT NOT NULL DEFAULT '',
            admin_chat_id TEXT NOT NULL DEFAULT '',
            ai_api_key TEXT NOT NULL DEFAULT '',
            token TEXT NOT NULL DEFAULT '',
            bot_username TEXT NOT NULL DEFAULT '',
            msg_count INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'stopped',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS leads (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL DEFAULT 1,
            bot_id INTEGER NOT NULL,
            bot_name TEXT NOT NULL,
            customer_name TEXT NOT NULL,
            phone TEXT NOT NULL DEFAULT '',
            message TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'new',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS upgrade_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            user_email TEXT NOT NULL,
            requested_plan TEXT NOT NULL,
            payment_note TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'pending',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    # Safe column migrations for existing DB
    bot_cols = {r[1] for r in conn.execute("PRAGMA table_info(bots)").fetchall()}
    for col, ddl in [
        ("user_id", "INTEGER NOT NULL DEFAULT 1"),
        ("menu_buttons", "TEXT NOT NULL DEFAULT ''"),
        ("admin_chat_id", "TEXT NOT NULL DEFAULT ''"),
        ("ai_api_key", "TEXT NOT NULL DEFAULT ''"),
        ("msg_count", "INTEGER NOT NULL DEFAULT 0"),
    ]:
        if col not in bot_cols:
            conn.execute(f"ALTER TABLE bots ADD COLUMN {col} {ddl}")

    user_cols = {r[1] for r in conn.execute("PRAGMA table_info(users)").fetchall()}
    for col, ddl in [
        ("email_verified", "INTEGER NOT NULL DEFAULT 0"),
        ("verify_code", "TEXT NOT NULL DEFAULT ''"),
        ("plan_expires_at", "TEXT NOT NULL DEFAULT ''"),
    ]:
        if col not in user_cols:
            conn.execute(f"ALTER TABLE users ADD COLUMN {col} {ddl}")

    lead_cols = {r[1] for r in conn.execute("PRAGMA table_info(leads)").fetchall()}
    for col, ddl in [
        ("user_id", "INTEGER NOT NULL DEFAULT 1"),
        ("status", "TEXT NOT NULL DEFAULT 'new'"),
    ]:
        if col not in lead_cols:
            conn.execute(f"ALTER TABLE leads ADD COLUMN {col} {ddl}")

    # Ensure default demo user exists
    demo = conn.execute("SELECT id FROM users WHERE email = 'demo@botcraft.ai'").fetchone()
    if not demo:
        conn.execute(
            "INSERT INTO users (email, full_name, password_hash, plan) VALUES (?, ?, ?, ?)",
            ("demo@botcraft.ai", "Demo Founder", hash_password("demo1234"), "pro"),
        )
    conn.commit()
    conn.close()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    running_bots = conn.execute("SELECT id, token FROM bots WHERE status = 'running'").fetchall()
    conn.close()
    for row in running_bots:
        if row["token"]:
            runner.start_bot(row["id"])
    yield
    await runner.stop_all()


app = FastAPI(title="BotCraft AI Pro", lifespan=lifespan)
os.makedirs(STATIC_DIR, exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


async def check_and_expire_plan(conn: sqlite3.Connection, user: sqlite3.Row) -> sqlite3.Row:
    exp = (user["plan_expires_at"] if "plan_expires_at" in user.keys() else "").strip()
    if user["plan"] != "free" and exp:
        try:
            exp_dt = datetime.datetime.fromisoformat(exp)
            if datetime.datetime.utcnow() >= exp_dt:
                conn.execute("UPDATE users SET plan = 'free', plan_expires_at = '' WHERE id = ?", (user["id"],))
                rows = conn.execute("SELECT id FROM bots WHERE user_id = ? AND status = 'running'", (user["id"],)).fetchall()
                for r in rows:
                    await runner.stop_bot(r["id"])
                conn.execute("UPDATE bots SET status = 'stopped' WHERE user_id = ?", (user["id"],))
                conn.commit()
                user = conn.execute("SELECT * FROM users WHERE id = ?", (user["id"],)).fetchone()
        except Exception:
            pass
    return user


async def get_current_user(authorization: Optional[str] = Header(default=None)) -> sqlite3.Row:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    if authorization and authorization.startswith("Bearer "):
        tok = authorization[7:].strip()
        sess = conn.execute("SELECT user_id FROM sessions WHERE token = ?", (tok,)).fetchone()
        if sess:
            user = conn.execute("SELECT * FROM users WHERE id = ?", (sess["user_id"],)).fetchone()
            if user:
                user = await check_and_expire_plan(conn, user)
                conn.close()
                return user
    conn.close()
    raise HTTPException(status_code=401, detail="Please sign in first")


class AuthRegister(BaseModel):
    email: str
    full_name: str
    password: str


class AuthLogin(BaseModel):
    email: str
    password: str


class AuthVerify(BaseModel):
    email: str
    code: str


class BotCreate(BaseModel):
    name: str
    template: str = "ai_support"
    welcome_msg: str
    faq_rules: str = ""
    menu_buttons: str = ""
    admin_chat_id: str = ""
    ai_api_key: str = ""
    token: str = ""


class SimulateReq(BaseModel):
    message: str
    customer_name: Optional[str] = "Demo User"


class LeadUpdate(BaseModel):
    status: str


class UpgradeReq(BaseModel):
    plan: str
    payment_note: str = ""


class AdminPlanUpdate(BaseModel):
    plan: str
    request_id: Optional[int] = None


PLAN_LIMITS = {
    "free": {"bots": 1, "msgs": 50},
    "pro": {"bots": 5, "msgs": 100_000},
    "business": {"bots": 999, "msgs": 1_000_000},
}


class VoiceReq(BaseModel):
    text: str
    voice: str = "en-US-AndrewMultilingualNeural"
    rate: str = "+0%"
    pitch: str = "+0Hz"
    engine: str = "auto"
    elevenlabs_key: str = ""


def mask_token(token: str) -> str:
    t = (token or "").strip()
    if len(t) <= 10:
        return "Simulator Mode" if not t else "***"
    return f"{t[:6]}...{t[-4:]}"


def serialize_bot(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "name": row["name"],
        "template": row["template"],
        "welcome_msg": row["welcome_msg"],
        "faq_rules": row["faq_rules"],
        "menu_buttons": row["menu_buttons"] if "menu_buttons" in row.keys() else "",
        "admin_chat_id": row["admin_chat_id"] if "admin_chat_id" in row.keys() else "",
        "has_ai_key": bool((row["ai_api_key"] if "ai_api_key" in row.keys() else "").strip()),
        "token_masked": mask_token(row["token"]),
        "has_token": bool(row["token"].strip()),
        "bot_username": row["bot_username"],
        "msg_count": row["msg_count"] if "msg_count" in row.keys() else 0,
        "status": row["status"],
        "created_at": row["created_at"],
    }


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/health")
def health():
    return {"status": "ok", "service": "botcraft-ai-pro"}


def send_verification_email(to_email: str, code: str) -> bool:
    smtp_host = os.getenv("SMTP_HOST", "smtp.gmail.com").strip()
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    smtp_user = os.getenv("SMTP_USER", "").strip()
    smtp_pass = os.getenv("SMTP_PASS", "").strip()
    if not smtp_user or not smtp_pass:
        return False
    msg = EmailMessage()
    msg["Subject"] = f"BotCraft AI Verification Code: {code}"
    msg["From"] = smtp_user
    msg["To"] = to_email
    msg.set_content(f"Your BotCraft AI verification code is: {code}\n\nEnter this code to activate your workspace.")
    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=10) as s:
            s.starttls()
            s.login(smtp_user, smtp_pass)
            s.send_message(msg)
        return True
    except Exception:
        return False


@app.post("/api/auth/register")
def register(req: AuthRegister):
    email = req.email.strip().lower()
    if not email or len(email) < 3 or len(req.password) < 4:
        raise HTTPException(status_code=400, detail="Valid email/username (3+ chars) and password (4+ chars) required")
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    if conn.execute("SELECT id FROM users WHERE email = ?", (email,)).fetchone():
        conn.close()
        raise HTTPException(status_code=400, detail="Account already registered")
    cur = conn.execute(
        "INSERT INTO users (email, full_name, password_hash, plan, email_verified, verify_code) VALUES (?, ?, ?, 'free', 1, '')",
        (email, req.full_name.strip() or email, hash_password(req.password)),
    )
    uid = cur.lastrowid
    tok = secrets.token_urlsafe(32)
    conn.execute("INSERT INTO sessions (token, user_id) VALUES (?, ?)", (tok, uid))
    conn.commit()
    conn.close()
    return {
        "token": tok,
        "user": {"id": uid, "email": email, "full_name": req.full_name.strip() or email, "plan": "free"},
    }


@app.post("/api/auth/login")
def login(req: AuthLogin):
    email = req.email.strip().lower()
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    user = conn.execute("SELECT * FROM users WHERE email = ?", (email,)).fetchone()
    if not user or not verify_password(req.password, user["password_hash"]):
        conn.close()
        raise HTTPException(status_code=401, detail="Invalid email/username or password")
    tok = secrets.token_urlsafe(32)
    conn.execute("INSERT INTO sessions (token, user_id) VALUES (?, ?)", (tok, user["id"]))
    conn.commit()
    conn.close()
    return {
        "token": tok,
        "user": {"id": user["id"], "email": user["email"], "full_name": user["full_name"], "plan": user["plan"]},
    }


@app.get("/api/auth/me")
def me(user: sqlite3.Row = Depends(get_current_user)):
    return {
        "id": user["id"],
        "email": user["email"],
        "full_name": user["full_name"],
        "plan": user["plan"],
        "is_demo": user["email"] == "demo@botcraft.ai",
    }


@app.get("/api/stats")
def stats(user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    bots_total = conn.execute("SELECT COUNT(*) FROM bots WHERE user_id = ?", (user["id"],)).fetchone()[0]
    bots_running = conn.execute("SELECT COUNT(*) FROM bots WHERE user_id = ? AND status = 'running'", (user["id"],)).fetchone()[0]
    msgs_total = conn.execute("SELECT COALESCE(SUM(msg_count), 0) FROM bots WHERE user_id = ?", (user["id"],)).fetchone()[0]
    leads_total = conn.execute("SELECT COUNT(*) FROM leads WHERE user_id = ?", (user["id"],)).fetchone()[0]
    conn.close()
    return {
        "bots_total": bots_total,
        "bots_running": bots_running,
        "msgs_total": msgs_total,
        "leads_total": leads_total,
        "plan": user["plan"],
        "plan_expires_at": user["plan_expires_at"] if "plan_expires_at" in user.keys() else "",
    }


@app.get("/api/bots")
def list_bots(user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("SELECT * FROM bots WHERE user_id = ? ORDER BY id DESC", (user["id"],)).fetchall()
    conn.close()
    return [serialize_bot(r) for r in rows]


@app.post("/api/bots")
async def create_bot(payload: BotCreate, user: sqlite3.Row = Depends(get_current_user)):
    limits = PLAN_LIMITS.get(user["plan"], PLAN_LIMITS["free"])
    conn_chk = sqlite3.connect(DB_PATH)
    cnt = conn_chk.execute("SELECT COUNT(*) FROM bots WHERE user_id = ?", (user["id"],)).fetchone()[0]
    conn_chk.close()
    if cnt >= limits["bots"]:
        raise HTTPException(
            status_code=402,
            detail=f"{user['plan'].upper()} plan limit reached ({limits['bots']} bot). Please upgrade to Pro or Business!",
        )

    token = payload.token.strip()
    username = ""
    if token:
        try:
            me_data = await runner.verify_token(token)
            username = me_data.get("username", "")
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Telegram token error: {exc}")

    conn = sqlite3.connect(DB_PATH)
    cur = conn.execute(
        """
        INSERT INTO bots (user_id, name, template, welcome_msg, faq_rules, menu_buttons, admin_chat_id, ai_api_key, token, bot_username, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            user["id"],
            payload.name.strip(),
            payload.template.strip(),
            payload.welcome_msg.strip(),
            payload.faq_rules.strip(),
            payload.menu_buttons.strip(),
            payload.admin_chat_id.strip(),
            payload.ai_api_key.strip(),
            token,
            username,
            "running" if token else "stopped",
        ),
    )
    bot_id = cur.lastrowid
    conn.commit()
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM bots WHERE id = ?", (bot_id,)).fetchone()
    conn.close()

    if token:
        runner.start_bot(bot_id)
    return serialize_bot(row)


@app.post("/api/bots/{bot_id}/start")
async def start_bot(bot_id: int, user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM bots WHERE id = ? AND user_id = ?", (bot_id, user["id"])).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="Bot not found")
    conn.execute("UPDATE bots SET status = 'running' WHERE id = ?", (bot_id,))
    conn.commit()
    row = conn.execute("SELECT * FROM bots WHERE id = ?", (bot_id,)).fetchone()
    conn.close()
    if row["token"].strip():
        runner.start_bot(bot_id)
    return serialize_bot(row)


@app.post("/api/bots/{bot_id}/stop")
async def stop_bot(bot_id: int, user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM bots WHERE id = ? AND user_id = ?", (bot_id, user["id"])).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="Bot not found")
    await runner.stop_bot(bot_id)
    conn.execute("UPDATE bots SET status = 'stopped' WHERE id = ?", (bot_id,))
    conn.commit()
    row = conn.execute("SELECT * FROM bots WHERE id = ?", (bot_id,)).fetchone()
    conn.close()
    return serialize_bot(row)


@app.delete("/api/bots/{bot_id}")
async def delete_bot(bot_id: int, user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute("SELECT id FROM bots WHERE id = ? AND user_id = ?", (bot_id, user["id"])).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="Bot not found")
    await runner.stop_bot(bot_id)
    conn.execute("DELETE FROM bots WHERE id = ?", (bot_id,))
    conn.commit()
    conn.close()
    return {"deleted": bot_id}


@app.post("/api/bots/{bot_id}/simulate")
async def simulate_bot(bot_id: int, req: SimulateReq, user: sqlite3.Row = Depends(get_current_user)):
    limits = PLAN_LIMITS.get(user["plan"], PLAN_LIMITS["free"])
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    total_msgs = conn.execute("SELECT COALESCE(SUM(msg_count), 0) FROM bots WHERE user_id = ?", (user["id"],)).fetchone()[0]
    if total_msgs >= limits["msgs"]:
        conn.close()
        raise HTTPException(
            status_code=402,
            detail=f"{user['plan'].upper()} plan limit ({limits['msgs']} messages) reached. Upgrade to Pro for unlimited messages!",
        )
    row = conn.execute("SELECT * FROM bots WHERE id = ? AND user_id = ?", (bot_id, user["id"])).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="Bot not found")
    conn.execute("UPDATE bots SET msg_count = COALESCE(msg_count, 0) + 1 WHERE id = ?", (bot_id,))
    reply, is_lead, phone = await generate_bot_reply(
        row["template"],
        row["name"],
        row["welcome_msg"],
        row["faq_rules"],
        req.message,
        req.customer_name or "Demo User",
        row["ai_api_key"] if "ai_api_key" in row.keys() else "",
    )
    if is_lead:
        conn.execute(
            "INSERT INTO leads (user_id, bot_id, bot_name, customer_name, phone, message, status) VALUES (?, ?, ?, ?, ?, ?, 'new')",
            (user["id"], bot_id, row["name"], req.customer_name or "Demo User", phone, req.message),
        )
    conn.commit()
    conn.close()
    return {"reply": reply, "saved_lead": is_lead}


@app.get("/api/leads")
def list_leads(user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("SELECT * FROM leads WHERE user_id = ? ORDER BY id DESC LIMIT 100", (user["id"],)).fetchall()
    conn.close()
    return [dict(r) for r in rows]


@app.patch("/api/leads/{lead_id}")
def update_lead(lead_id: int, req: LeadUpdate, user: sqlite3.Row = Depends(get_current_user)):
    if req.status not in ("new", "contacted", "closed"):
        raise HTTPException(status_code=400, detail="Invalid status")
    conn = sqlite3.connect(DB_PATH)
    conn.execute("UPDATE leads SET status = ? WHERE id = ? AND user_id = ?", (req.status, lead_id, user["id"]))
    conn.commit()
    conn.close()
    return {"id": lead_id, "status": req.status}


@app.post("/api/billing/upgrade")
def request_upgrade(req: UpgradeReq, user: sqlite3.Row = Depends(get_current_user)):
    if req.plan not in ("pro", "business"):
        raise HTTPException(status_code=400, detail="Invalid plan")
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO upgrade_requests (user_id, user_email, requested_plan, payment_note, status) VALUES (?, ?, ?, ?, 'pending')",
        (user["id"], user["email"], req.plan, req.payment_note.strip()),
    )
    conn.commit()
    conn.close()
    return {"status": "pending", "message": f"Upgrade request for {req.plan.upper()} submitted! Admin will activate it shortly."}


def verify_admin(x_admin_pin: Optional[str] = Header(default=None)):
    expected = os.getenv("ADMIN_PIN", "2007.1981").strip()
    if (x_admin_pin or "").strip() != expected:
        raise HTTPException(status_code=403, detail="Invalid Admin PIN")
    return True


@app.get("/api/admin/overview")
def admin_overview(_: bool = Depends(verify_admin)):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    users = [
        dict(r)
        for r in conn.execute(
            """
            SELECT u.id, u.email, u.full_name, u.plan, u.email_verified, u.created_at,
                   (SELECT COUNT(*) FROM bots b WHERE b.user_id = u.id) AS bot_count,
                   (SELECT COALESCE(SUM(msg_count), 0) FROM bots b WHERE b.user_id = u.id) AS msg_count
            FROM users u ORDER BY u.id DESC
            """
        ).fetchall()
    ]
    requests = [
        dict(r) for r in conn.execute("SELECT * FROM upgrade_requests ORDER BY id DESC LIMIT 30").fetchall()
    ]
    totals = {
        "users": len(users),
        "bots": conn.execute("SELECT COUNT(*) FROM bots").fetchone()[0],
        "leads": conn.execute("SELECT COUNT(*) FROM leads").fetchone()[0],
        "pending_upgrades": sum(1 for r in requests if r["status"] == "pending"),
    }
    conn.close()
    return {"totals": totals, "users": users, "requests": requests}


@app.post("/api/admin/users/{user_id}/plan")
def admin_set_plan(user_id: int, req: AdminPlanUpdate, _: bool = Depends(verify_admin)):
    if req.plan not in ("free", "pro", "business"):
        raise HTTPException(status_code=400, detail="Invalid plan")
    exp_str = ""
    if req.plan in ("pro", "business"):
        exp_str = (datetime.datetime.utcnow() + datetime.timedelta(days=30)).isoformat(timespec="seconds")
    conn = sqlite3.connect(DB_PATH)
    conn.execute("UPDATE users SET plan = ?, plan_expires_at = ? WHERE id = ?", (req.plan, exp_str, user_id))
    if req.request_id:
        conn.execute("UPDATE upgrade_requests SET status = 'approved' WHERE id = ?", (req.request_id,))
    conn.commit()
    conn.close()
    return {"user_id": user_id, "plan": req.plan, "plan_expires_at": exp_str}


@app.get("/api/leads/export")
def export_leads(user: sqlite3.Row = Depends(get_current_user)):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("SELECT bot_name, customer_name, phone, message, status, created_at FROM leads WHERE user_id = ? ORDER BY id DESC", (user["id"],)).fetchall()
    conn.close()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["Bot", "Customer", "Phone", "Message", "Status", "Created At"])
    for r in rows:
        w.writerow([r["bot_name"], r["customer_name"], r["phone"], r["message"], r["status"], r["created_at"]])
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=leads.csv"},
    )


ELEVENLABS_VOICE_MAP = {
    "el_adam": "pNInz6obpgDQGcFmaJgB",
    "el_rachel": "21m00Tcm4TlvDq8ikWAM",
    "el_antoni": "ErXwobaYiN019PkySvjV",
}


@app.post("/api/voice/generate")
async def generate_voice(req: VoiceReq):
    text = (req.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Text is required")
    if len(text) > 3000:
        raise HTTPException(status_code=400, detail="Text max length is 3000 characters")

    el_key = (req.elevenlabs_key or os.getenv("ELEVENLABS_API_KEY", "")).strip()
    use_el = req.engine == "elevenlabs" or (req.engine == "auto" and bool(el_key) and req.voice.startswith("el_"))

    fid = uuid.uuid4().hex[:12]
    raw_path = os.path.join(AUDIO_DIR, f"{fid}_raw.mp3")
    out_path = os.path.join(AUDIO_DIR, f"{fid}.mp3")

    if use_el:
        if not el_key:
            raise HTTPException(status_code=400, detail="ElevenLabs API key not configured")
        voice_id = ELEVENLABS_VOICE_MAP.get(req.voice, "pNInz6obpgDQGcFmaJgB")
        async with httpx.AsyncClient(timeout=45) as client:
            r = await client.post(
                f"https://api.elevenlabs.io/v1/text-to-speech/{voice_id}",
                headers={"xi-api-key": el_key, "Content-Type": "application/json"},
                json={"text": text, "model_id": "eleven_multilingual_v2"},
            )
            if r.status_code != 200:
                raise HTTPException(status_code=400, detail=f"ElevenLabs error: {r.text[:200]}")
            with open(out_path, "wb") as f:
                f.write(r.content)
        return {"url": f"/static/audio/{fid}.mp3", "engine_used": "elevenlabs"}

    voice_name = req.voice if not req.voice.startswith("el_") else "en-US-AndrewMultilingualNeural"
    comm = edge_tts.Communicate(text, voice_name, rate=req.rate, pitch=req.pitch)
    with open(raw_path, "wb") as f:
        async for ch in comm.stream():
            if ch["type"] == "audio":
                f.write(ch["data"])

    try:
        subprocess.run(
            [
                "ffmpeg", "-y", "-i", raw_path,
                "-af", "equalizer=f=120:width_type=h:width=80:g=2,acompressor=threshold=-18dB:ratio=3:attack=10:release=100,loudnorm=I=-14:TP=-1.5:LRA=11",
                "-b:a", "192k", out_path,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        os.remove(raw_path)
    except Exception:
        os.replace(raw_path, out_path)

    return {"url": f"/static/audio/{fid}.mp3", "engine_used": "neural-studio"}
