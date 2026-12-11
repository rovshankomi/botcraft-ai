import asyncio
import datetime
import logging
import os
import re
from typing import Dict

import httpx

from db import decrypt_secret, get_conn

logger = logging.getLogger("botcraft.engine")


async def ask_llm_if_configured(ai_api_key: str, bot_name: str, faq_rules: str, user_text: str) -> str:
    """Call OpenAI or Gemini if an API key is configured; return empty string on fallback."""
    key = (ai_api_key or os.getenv("OPENAI_API_KEY", "") or os.getenv("GEMINI_API_KEY", "")).strip()
    if not key:
        return ""
    system_prompt = (
        f"You are {bot_name}, a helpful, concise, professional Telegram business assistant. "
        f"Reply in the same language as the user (Uzbek, Russian, or English). "
        f"Use ONLY this business knowledge base when answering:\n{faq_rules or 'General helpful assistant.'}"
    )
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            if key.startswith("sk-"):
                r = await client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                    json={
                        "model": "gpt-4o-mini",
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_text},
                        ],
                        "max_tokens": 300,
                    },
                )
                if r.status_code == 200:
                    return r.json()["choices"][0]["message"]["content"].strip()
            elif key.startswith("AIza"):
                r = await client.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={key}",
                    json={
                        "contents": [{"parts": [{"text": f"{system_prompt}\n\nUser: {user_text}"}]}]
                    },
                )
                if r.status_code == 200:
                    return r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
    except Exception as exc:
        logger.warning("LLM fallback (%s)", exc)
    return ""


async def generate_bot_reply(
    template: str,
    bot_name: str,
    welcome_msg: str,
    faq_rules: str,
    user_text: str,
    user_name: str = "Customer",
    ai_api_key: str = "",
) -> tuple[str, bool, str]:
    """Generate a smart reply based on template, AI key, and custom rules.

    Returns (reply_text, is_lead, extracted_phone).
    """
    txt = (user_text or "").strip()
    low = txt.lower()

    if low in ("/start", "start", "salom", "assalomu alaykum", "hello", "hi", "привет"):
        return welcome_msg, False, ""

    phone_match = re.search(r"(\+?\d[\d\s\-]{7,15}\d)", txt)
    phone = phone_match.group(1).strip() if phone_match else ""

    # Exact / button / command match in custom rules first ("trigger => reply" or "trigger: reply")
    if faq_rules:
        for line in faq_rules.splitlines():
            clean = line.strip()
            if not clean:
                continue
            sep = "=>" if "=>" in clean else (":" if ":" in clean else None)
            if sep:
                trig, ans = clean.split(sep, 1)
                if trig.strip().lower() == low:
                    return ans.strip(), bool(phone), phone

    if template in ("lead_collector", "booking"):
        if phone or any(k in low for k in ("buy", "order", "zakaz", "buyurtma", "bron", "band", "book", "narx", "price", "kerak")):
            reply = (
                f"✅ Rahmat, {user_name}! So'rovingiz ({bot_name}) qabul qilindi. "
                f"Menejerimiz tez orada siz bilan bog'lanadi."
            )
            return reply, True, phone

    llm_ans = await ask_llm_if_configured(ai_api_key, bot_name, faq_rules, txt)
    if llm_ans:
        return llm_ans, bool(phone), phone

    if faq_rules:
        best_line = ""
        best_score = 0
        words = [w for w in re.findall(r"\w+", low) if len(w) >= 2]
        for line in faq_rules.splitlines():
            clean = line.strip()
            if not clean:
                continue
            line_low = clean.lower()
            score = sum(1 for w in words if w in line_low)
            if score > best_score:
                best_score = score
                best_line = clean
        if best_score > 0 and best_line:
            sep = "=>" if "=>" in best_line else (":" if ":" in best_line else None)
            if sep:
                _, ans = best_line.split(sep, 1)
                return ans.strip(), bool(phone), phone
            return best_line, bool(phone), phone

    if phone:
        return f"✅ Rahmat, {user_name}! Raqamingiz ({phone}) saqlandi, tez orada bog'lanamiz.", True, phone

    if template == "reminder":
        return f"{welcome_msg}\n\n📅 Jadval:\n{faq_rules or '24/7 faol'}", False, ""

    return (
        f"Murojaatingiz uchun rahmat ({bot_name})! "
        f"Savolingizni yoki telefon raqamingizni qoldiring — tez orada javob beramiz.",
        False,
        "",
    )


def build_reply_markup(menu_buttons: str) -> dict | None:
    btns = [b.strip() for b in (menu_buttons or "").split(",") if b.strip()]
    if not btns:
        return None
    rows = [[{"text": b}] for b in btns[:6]]
    if len(btns) >= 2:
        rows = [[{"text": btns[i]} for i in range(j, min(j + 2, len(btns)))] for j in range(0, min(6, len(btns)), 2)]
    return {"keyboard": rows, "resize_keyboard": True}


class BotRunnerManager:
    """Manages live asyncio polling tasks for user-configured Telegram bots."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.tasks: Dict[int, asyncio.Task] = {}

    def is_running(self, bot_id: int) -> bool:
        t = self.tasks.get(bot_id)
        return t is not None and not t.done()

    async def verify_token(self, token: str) -> dict:
        url = f"https://api.telegram.org/bot{token}/getMe"
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(url)
            data = r.json()
            if not data.get("ok"):
                raise ValueError(data.get("description", "Invalid Telegram bot token"))
            return data["result"]

    def start_bot(self, bot_id: int) -> None:
        if self.is_running(bot_id):
            return
        task = asyncio.create_task(self._poll_loop(bot_id))
        self.tasks[bot_id] = task

    async def stop_bot(self, bot_id: int) -> None:
        task = self.tasks.pop(bot_id, None)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def stop_all(self) -> None:
        for bid in list(self.tasks.keys()):
            await self.stop_bot(bid)

    def _get_bot_row(self, bot_id: int):
        conn = get_conn(self.db_path)
        row = conn.execute("SELECT * FROM bots WHERE id = ?", (bot_id,)).fetchone()
        conn.close()
        return row

    def _record_message(self, bot_id: int) -> None:
        conn = get_conn(self.db_path)
        conn.execute("UPDATE bots SET msg_count = COALESCE(msg_count, 0) + 1 WHERE id = ?", (bot_id,))
        conn.commit()
        conn.close()

    def _save_subscriber(self, bot_id: int, chat_id: int, first_name: str) -> None:
        conn = get_conn(self.db_path)
        try:
            exists = conn.execute(
                "SELECT 1 FROM bot_subscribers WHERE bot_id = ? AND chat_id = ?",
                (bot_id, str(chat_id)),
            ).fetchone()
            if not exists:
                conn.execute(
                    "INSERT INTO bot_subscribers (bot_id, chat_id, first_name) VALUES (?, ?, ?)",
                    (bot_id, str(chat_id), first_name),
                )
                conn.commit()
        finally:
            conn.close()

    def _save_lead(self, user_id: int, bot_id: int, bot_name: str, user_name: str, phone: str, message: str) -> None:
        conn = get_conn(self.db_path)
        conn.execute(
            "INSERT INTO leads (user_id, bot_id, bot_name, customer_name, phone, message, status) VALUES (?, ?, ?, ?, ?, ?, 'new')",
            (user_id, bot_id, bot_name, user_name, phone, message),
        )
        conn.commit()
        conn.close()

    def _is_subscription_expired(self, user_id: int) -> bool:
        conn = get_conn(self.db_path)
        u = conn.execute("SELECT plan, plan_expires_at FROM users WHERE id = ?", (user_id,)).fetchone()
        if u and u["plan"] != "free" and (u["plan_expires_at"] or "").strip():
            try:
                if datetime.datetime.utcnow() >= datetime.datetime.fromisoformat(u["plan_expires_at"]):
                    conn.execute("UPDATE users SET plan = 'free', plan_expires_at = '' WHERE id = ?", (user_id,))
                    conn.execute("UPDATE bots SET status = 'stopped' WHERE user_id = ?", (user_id,))
                    conn.commit()
                    conn.close()
                    return True
            except Exception:
                pass
        conn.close()
        return False

    async def _poll_loop(self, bot_id: int) -> None:
        offset = 0
        async with httpx.AsyncClient(timeout=35) as client:
            while True:
                row = self._get_bot_row(bot_id)
                if not row or row["status"] != "running" or not row["token"]:
                    break
                uid = row["user_id"] if "user_id" in row.keys() else 1
                if self._is_subscription_expired(uid):
                    logger.info("Bot %s stopped: 30-day subscription expired.", bot_id)
                    break
                token = decrypt_secret(row["token"])
                if not token:
                    break
                try:
                    resp = await client.get(
                        f"https://api.telegram.org/bot{token}/getUpdates",
                        params={"offset": offset, "timeout": 20},
                    )
                    data = resp.json()
                    if not data.get("ok"):
                        logger.warning("Bot %s getUpdates error: %s", bot_id, data)
                        await asyncio.sleep(5)
                        continue
                    for upd in data.get("result", []):
                        offset = max(offset, upd["update_id"] + 1)
                        msg = upd.get("message") or {}
                        text = msg.get("text")
                        chat = msg.get("chat") or {}
                        chat_id = chat.get("id")
                        if not text or not chat_id:
                            continue
                        self._record_message(bot_id)
                        sender = msg.get("from") or {}
                        uname = sender.get("first_name") or sender.get("username") or "User"
                        self._save_subscriber(bot_id, chat_id, uname)
                        reply, is_lead, phone = await generate_bot_reply(
                            row["template"],
                            row["name"],
                            row["welcome_msg"],
                            row["faq_rules"],
                            text,
                            uname,
                            decrypt_secret(row["ai_api_key"] if "ai_api_key" in row.keys() else ""),
                        )
                        if is_lead:
                            uid = row["user_id"] if "user_id" in row.keys() else 1
                            self._save_lead(uid, bot_id, row["name"], uname, phone, text)
                            admin_cid = (row["admin_chat_id"] if "admin_chat_id" in row.keys() else "").strip()
                            if admin_cid:
                                alert_txt = (
                                    f"🔔 Yangi buyurtma ({row['name']})!\n"
                                    f"👤 Mijoz: {uname}\n"
                                    f"📞 Tel: {phone or '—'}\n"
                                    f"💬 Xabar: {text}"
                                )
                                await client.post(
                                    f"https://api.telegram.org/bot{token}/sendMessage",
                                    json={"chat_id": admin_cid, "text": alert_txt},
                                )
                        payload = {"chat_id": chat_id, "text": reply}
                        markup = build_reply_markup(row["menu_buttons"] if "menu_buttons" in row.keys() else "")
                        if markup:
                            payload["reply_markup"] = markup
                        await client.post(
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            json=payload,
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error("Bot %s poll error: %s", bot_id, exc)
                    await asyncio.sleep(4)
