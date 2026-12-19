"""
GC MANAGER  -  Pro Edition
Telegram group manager: moderation, welcome/goodbye, multi-autopost, broadcast, panels.
Python 3.10+ | aiogram 3.x | aiosqlite
"""
import asyncio
import html
import logging
import os
import re
import sys
import time
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from typing import NamedTuple, Optional

import aiosqlite

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:  # python-dotenv optional
    pass

from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatType, ParseMode
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramRetryAfter,
)
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (
    BotCommand,
    BotCommandScopeAllChatAdministrators,
    BotCommandScopeAllGroupChats,
    BotCommandScopeAllPrivateChats,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    CallbackQuery,
    ChatMemberUpdated,
    ChatPermissions,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

# ════════════════════════════════════════════════════════════════
# CONFIG (environment variables)
# ════════════════════════════════════════════════════════════════


def env_str(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def env_int(name: str, default: int) -> int:
    try:
        return int(env_str(name, str(default)))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(env_str(name, str(default)))
    except ValueError:
        return default


BOT_TOKEN = env_str("BOT_TOKEN")
OWNER_IDS = {int(x) for x in re.findall(r"-?\d+", env_str("OWNER_ID"))}
DB_PATH = env_str("DB_PATH", "gc_manager.db")
BRAND = env_str("BRAND_NAME", "GC Manager Pro")
LOG_LEVEL = env_str("LOG_LEVEL", "INFO").upper()

AUTO_DELETE = max(0, env_int("AUTO_DELETE_SECONDS", 120))
WELCOME_DELETE = max(0, env_int("WELCOME_DELETE_SECONDS", 120))
WARN_LIMIT = max(1, env_int("WARN_LIMIT", 3))
WARN_ACTION = env_str("WARN_ACTION", "mute").lower()
if WARN_ACTION not in ("mute", "kick", "ban"):
    WARN_ACTION = "mute"
MIN_INTERVAL = max(1, env_int("MIN_AUTOPOST_INTERVAL", 1))
TICK = max(0.5, env_float("SCHEDULER_TICK", 1))
SEND_DELAY = max(0.05, env_float("SEND_DELAY", 0.2))


try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo(env_str("TIMEZONE", "Asia/Kolkata"))
except Exception:
    TZ = timezone(timedelta(hours=5, minutes=30))

if not BOT_TOKEN:
    sys.exit("❌ BOT_TOKEN missing. Hosting panel ke Variables / .env me BOT_TOKEN add karo.")
if not OWNER_IDS:
    sys.exit("❌ OWNER_ID missing. Hosting panel ke Variables / .env me apna Telegram numeric ID add karo.")

logging.basicConfig(level=getattr(logging, LOG_LEVEL, logging.INFO),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gcmanager")

bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
GROUPS = (ChatType.GROUP, ChatType.SUPERGROUP)
STARTED_AT = time.time()
ME = None  # filled at startup

# ════════════════════════════════════════════════════════════════
# DATABASE
# ════════════════════════════════════════════════════════════════

SCHEMA = """
CREATE TABLE IF NOT EXISTS groups_db(chat_id INTEGER PRIMARY KEY, title TEXT, active INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS members(chat_id INTEGER, user_id INTEGER, username TEXT, first_name TEXT,
    active INTEGER DEFAULT 1, PRIMARY KEY(chat_id, user_id));
CREATE TABLE IF NOT EXISTS settings(chat_id INTEGER PRIMARY KEY, welcome_text TEXT, welcome_file_id TEXT,
    welcome_type TEXT, welcome_enabled INTEGER DEFAULT 1, rules TEXT DEFAULT 'Please follow the group rules.');
CREATE TABLE IF NOT EXISTS warnings(chat_id INTEGER, user_id INTEGER, count INTEGER DEFAULT 0, PRIMARY KEY(chat_id, user_id));
CREATE TABLE IF NOT EXISTS protected_messages(chat_id INTEGER, message_id INTEGER, PRIMARY KEY(chat_id, message_id));
CREATE TABLE IF NOT EXISTS notes(chat_id INTEGER, user_id INTEGER, note TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS action_logs(chat_id INTEGER, actor_id INTEGER, target_id INTEGER, action TEXT, reason TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS custom_mods(chat_id INTEGER, user_id INTEGER, PRIMARY KEY(chat_id, user_id));
CREATE TABLE IF NOT EXISTS bot_users(user_id INTEGER PRIMARY KEY, first_seen REAL);
CREATE TABLE IF NOT EXISTS pending_deletes(chat_id INTEGER, message_id INTEGER, delete_at REAL, PRIMARY KEY(chat_id, message_id));
CREATE TABLE IF NOT EXISTS autoposts(
    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, kind TEXT, file_id TEXT, text TEXT,
    interval_sec INTEGER NOT NULL, delay_sec INTEGER DEFAULT 10, enabled INTEGER DEFAULT 1,
    next_run REAL DEFAULT 0, last_sent REAL DEFAULT 0, target TEXT DEFAULT 'all',
    delete_after INTEGER DEFAULT 0, pin INTEGER DEFAULT 0, sent_count INTEGER DEFAULT 0, created_at REAL);
"""

EXTRA_SETTINGS_COLUMNS = {
    "goodbye_text": "TEXT",
    "goodbye_enabled": "INTEGER DEFAULT 1",
    "welcome_del": "INTEGER",
    "clean_service": "INTEGER DEFAULT 0",
}


class DB:
    def __init__(self, path: str):
        self.path = path
        self.conn: Optional[aiosqlite.Connection] = None

    async def open(self):
        folder = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(folder, exist_ok=True)
        self.conn = await aiosqlite.connect(self.path)
        self.conn.row_factory = aiosqlite.Row
        await self.conn.execute("PRAGMA journal_mode=WAL")
        await self.conn.execute("PRAGMA busy_timeout=5000")
        await self.conn.executescript(SCHEMA)
        cols = {r["name"] for r in await self.all("PRAGMA table_info(settings)")}
        for col, ddl in EXTRA_SETTINGS_COLUMNS.items():
            if col not in cols:
                await self.conn.execute(f"ALTER TABLE settings ADD COLUMN {col} {ddl}")
        await self.conn.commit()
        await self._migrate_legacy_autopost()

    async def _migrate_legacy_autopost(self):
        """Old single autopost (table auto_message) -> new autoposts table."""
        legacy = await self.one("SELECT name FROM sqlite_master WHERE type='table' AND name='auto_message'")
        if not legacy:
            return
        if await self.one("SELECT 1 FROM autoposts LIMIT 1"):
            return
        r = await self.one("SELECT file_id,kind,text,enabled,interval_hours FROM auto_message WHERE id=1")
        if r and (r["text"] or r["file_id"]):
            interval = max(MIN_INTERVAL, int(float(r["interval_hours"] or 1) * 3600))
            await self.exec(
                "INSERT INTO autoposts(name,kind,file_id,text,interval_sec,delay_sec,enabled,next_run,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                ("legacy", r["kind"] or "text", r["file_id"], html.escape(r["text"] or "", quote=False),
                 interval, 30, int(r["enabled"] or 0), time.time() + 30, time.time()))
            log.info("Legacy autopost migrated.")

    async def exec(self, sql, params=()):
        cur = await self.conn.execute(sql, params)
        await self.conn.commit()
        return cur

    async def one(self, sql, params=()):
        cur = await self.conn.execute(sql, params)
        row = await cur.fetchone()
        await cur.close()
        return row

    async def all(self, sql, params=()):
        cur = await self.conn.execute(sql, params)
        rows = await cur.fetchall()
        await cur.close()
        return rows

    async def close(self):
        if self.conn:
            await self.conn.close()


db = DB(DB_PATH)

# ════════════════════════════════════════════════════════════════
# SMALL HELPERS
# ════════════════════════════════════════════════════════════════

BG_TASKS: set = set()
INFLIGHT: set = set()


def spawn(coro):
    task = asyncio.create_task(coro)
    BG_TASKS.add(task)
    task.add_done_callback(BG_TASKS.discard)
    return task


def esc(value) -> str:
    return html.escape(str(value if value is not None else ""), quote=False)


def mention(user) -> str:
    return f'<a href="tg://user?id={user.id}">{esc(user.full_name)}</a>'


def is_owner(uid: Optional[int]) -> bool:
    return uid in OWNER_IDS


def now_ts() -> float:
    return time.time()


_DUR_FULL = re.compile(r"(?:\d+[smhd]?)+")
_DUR_PART = re.compile(r"(\d+)([smhd]?)")
_UNITS = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_duration(text: str) -> Optional[int]:
    """'30' / '30s' / '5m' / '2h' / '1d' / '1h30m'  ->  seconds. Bare number = seconds."""
    s = (text or "").strip().lower().replace(" ", "")
    if not s or not _DUR_FULL.fullmatch(s):
        return None
    return sum(int(n) * _UNITS[u] for n, u in _DUR_PART.findall(s))


def fmt_duration(sec) -> str:
    sec = int(max(0, sec or 0))
    if sec == 0:
        return "0s"
    parts = []
    for name, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        if sec >= size:
            parts.append(f"{sec // size}{name}")
            sec %= size
    return " ".join(parts)


def make_perms(allow: bool) -> ChatPermissions:
    return ChatPermissions(
        can_send_messages=allow, can_send_audios=allow, can_send_documents=allow,
        can_send_photos=allow, can_send_videos=allow, can_send_video_notes=allow,
        can_send_voice_notes=allow, can_send_polls=allow, can_send_other_messages=allow,
        can_add_web_page_previews=allow)


def html_after_command(m: Message) -> str:
    """Message text (with formatting kept as HTML) without the leading /command."""
    raw = m.html_text or ""
    return re.sub(r"^/\w+(@\w+)?\s*", "", raw, count=1).strip()


def extract_media(msg: Message):
    if msg.photo:
        return "photo", msg.photo[-1].file_id
    if msg.video:
        return "video", msg.video.file_id
    if msg.animation:
        return "animation", msg.animation.file_id
    if msg.document:
        return "document", msg.document.file_id
    return "text", None


def extract_content(msg: Message):
    kind, file_id = extract_media(msg)
    text = (msg.html_text or "") if (msg.text or msg.caption) else ""
    return kind, file_id, text


async def send_content(chat_id: int, kind: str, file_id: Optional[str], text: str, reply_markup=None):
    """Send text or media (+caption). Long captions are sent as a follow-up message."""
    text = text or ""
    if kind == "text" or not file_id:
        if not text.strip():
            raise ValueError("empty message")
        return await bot.send_message(chat_id, text, reply_markup=reply_markup)
    caption = text if len(text) <= 1024 else None
    senders = {
        "photo": lambda: bot.send_photo(chat_id, file_id, caption=caption, reply_markup=reply_markup),
        "video": lambda: bot.send_video(chat_id, file_id, caption=caption, reply_markup=reply_markup),
        "animation": lambda: bot.send_animation(chat_id, file_id, caption=caption, reply_markup=reply_markup),
        "document": lambda: bot.send_document(chat_id, file_id, caption=caption, reply_markup=reply_markup),
    }
    sent = await senders.get(kind, senders["photo"])()
    if caption is None and text.strip():
        await bot.send_message(chat_id, text)
    return sent


async def safe_answer(c: CallbackQuery, text: str = None, alert: bool = False):
    with suppress(Exception):
        await c.answer(text, show_alert=alert)


async def safe_edit(c: CallbackQuery, text: str, markup=None):
    try:
        await c.message.edit_text(text, reply_markup=markup)
    except TelegramBadRequest as e:
        if "not modified" in str(e).lower():
            return
        with suppress(Exception):
            await c.message.answer(text, reply_markup=markup)
    except Exception as e:
        log.warning("edit failed: %s", e)


# ───────── persistent auto-delete of bot replies ─────────

async def schedule_delete(chat_id: int, message_id: int, seconds: Optional[int]):
    if seconds and seconds > 0:
        await db.exec("INSERT OR REPLACE INTO pending_deletes VALUES(?,?,?)",
                      (chat_id, message_id, now_ts() + seconds))


async def say(m: Message, text: str, permanent: bool = False, **kw):
    """Reply (HTML). Auto-deletes in groups unless permanent. Never raises."""
    sent = None
    for attempt in range(3):
        try:
            sent = await m.reply(text, **kw)
            break
        except TelegramBadRequest as e:
            msg = str(e).lower()
            if "parse entities" in msg or "can't parse" in msg:
                kw["parse_mode"] = None
                continue
            try:
                sent = await m.answer(text, **kw)
            except Exception as e2:
                log.warning("say failed: %s", e2)
            break
        except TelegramRetryAfter as e:
            await asyncio.sleep(min(e.retry_after + 1, 30))
        except Exception as e:
            log.warning("say failed: %s", e)
            break
    if sent and not permanent and m.chat.type in GROUPS:
        with suppress(Exception):
            await schedule_delete(m.chat.id, sent.message_id, AUTO_DELETE)
    return sent


# ───────── settings helpers ─────────

async def get_settings(chat_id: int) -> dict:
    r = await db.one("SELECT * FROM settings WHERE chat_id=?", (chat_id,))
    d = dict(r) if r else {}
    return {
        "welcome_text": d.get("welcome_text"), "welcome_file_id": d.get("welcome_file_id"),
        "welcome_type": d.get("welcome_type"),
        "welcome_enabled": 1 if d.get("welcome_enabled") is None else d["welcome_enabled"],
        "goodbye_text": d.get("goodbye_text"),
        "goodbye_enabled": 1 if d.get("goodbye_enabled") is None else d["goodbye_enabled"],
        "welcome_del": d.get("welcome_del"), "clean_service": d.get("clean_service") or 0,
        "rules": d.get("rules"),
    }


_SETTING_COLS = {"welcome_text", "welcome_file_id", "welcome_type", "welcome_enabled", "goodbye_text",
                 "goodbye_enabled", "welcome_del", "clean_service", "rules"}


async def set_setting(chat_id: int, **cols):
    assert set(cols) <= _SETTING_COLS
    await db.conn.execute("INSERT OR IGNORE INTO settings(chat_id) VALUES(?)", (chat_id,))
    for col, val in cols.items():
        await db.conn.execute(f"UPDATE settings SET {col}=? WHERE chat_id=?", (val, chat_id))
    await db.conn.commit()


async def log_action(chat_id, actor, target, action, reason=""):
    await db.exec("INSERT INTO action_logs VALUES(?,?,?,?,?,?)",
                  (chat_id, actor, target, action, reason, datetime.now(TZ).isoformat(timespec="seconds")))


# ───────── permissions ─────────

async def is_chat_admin(chat_id: int, user_id: int) -> bool:
    try:
        cm = await bot.get_chat_member(chat_id, user_id)
        return cm.status in ("administrator", "creator")
    except Exception:
        return False


async def is_staff(m: Message) -> bool:
    if m.sender_chat and m.sender_chat.id == m.chat.id:  # anonymous admin
        return True
    if not m.from_user:
        return False
    uid = m.from_user.id
    if is_owner(uid):
        return True
    if m.chat.type not in GROUPS:
        return False
    if await is_chat_admin(m.chat.id, uid):
        return True
    return bool(await db.one("SELECT 1 FROM custom_mods WHERE chat_id=? AND user_id=?", (m.chat.id, uid)))


async def need_admin(m: Message) -> bool:
    """Group + admin guard. Replies with the reason when it fails."""
    if m.chat.type not in GROUPS:
        await say(m, "⚠️ Ye command sirf group me chalta hai.")
        return False
    if not await is_staff(m):
        await say(m, "🚫 Ye command sirf group admins ke liye hai.")
        return False
    return True


async def need_owner_dm(m: Message) -> bool:
    """Owner-only guard. Completely SILENT for everyone else (no reply, no hint that the command exists)."""
    return bool(m.from_user and is_owner(m.from_user.id) and m.chat.type == ChatType.PRIVATE)


class Target(NamedTuple):
    id: int
    name: str


async def resolve_target(m: Message, args: list):
    """Find the user to act on: reply > text_mention > numeric ID > @username. Returns (Target|None, rest_args)."""
    r = m.reply_to_message
    if r and r.from_user and not r.sender_chat:
        return Target(r.from_user.id, r.from_user.full_name), args
    for ent in (m.entities or []):
        if ent.type == "text_mention" and ent.user:
            return Target(ent.user.id, ent.user.full_name), args
    if args:
        first = args[0]
        if first.lstrip("-").isdigit():
            uid = int(first)
            row = await db.one("SELECT first_name FROM members WHERE chat_id=? AND user_id=?", (m.chat.id, uid))
            return Target(uid, (row["first_name"] if row and row["first_name"] else f"User {uid}")), args[1:]
        if first.startswith("@") and len(first) > 1:
            row = await db.one("SELECT user_id,first_name FROM members WHERE chat_id=? AND lower(username)=lower(?)",
                               (m.chat.id, first[1:]))
            if row:
                return Target(row["user_id"], row["first_name"] or first), args[1:]
    return None, args


def tlink(t: Target) -> str:
    return f'<a href="tg://user?id={t.id}">{esc(t.name)}</a>'


async def guard_target(m: Message, t: Target) -> bool:
    """Refuse actions on the bot itself, owners and group admins."""
    if ME and t.id == ME.id:
        await say(m, "😅 Main khud par ye action nahi le sakta.")
        return False
    if is_owner(t.id) or await is_chat_admin(m.chat.id, t.id):
        await say(m, "🛡 Admin/owner par ye action nahi ho sakta.")
        return False
    return True


# ───────── tracking middleware ─────────

_TRACK_CACHE: dict = {}


class TrackMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        try:
            if isinstance(event, Message) and event.chat.type in GROUPS:
                await self.track(event)
        except Exception as e:
            log.debug("track failed: %s", e)
        return await handler(event, data)

    @staticmethod
    async def track(m: Message):
        u = m.from_user
        key = (m.chat.id, u.id if u else 0)
        ts = now_ts()
        if ts - _TRACK_CACHE.get(key, 0) < 600:
            return
        if len(_TRACK_CACHE) > 20000:
            _TRACK_CACHE.clear()
        _TRACK_CACHE[key] = ts
        await db.conn.execute(
            "INSERT INTO groups_db(chat_id,title,active) VALUES(?,?,1) "
            "ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title, active=1",
            (m.chat.id, m.chat.title or "Group"))
        if u and not u.is_bot:
            await db.conn.execute(
                "INSERT INTO members(chat_id,user_id,username,first_name,active) VALUES(?,?,?,?,1) "
                "ON CONFLICT(chat_id,user_id) DO UPDATE SET username=excluded.username, "
                "first_name=excluded.first_name, active=1",
                (m.chat.id, u.id, u.username, u.first_name))
        await db.conn.commit()


dp.message.outer_middleware(TrackMiddleware())

# ════════════════════════════════════════════════════════════════
# TEXTS & MENUS
# ════════════════════════════════════════════════════════════════

SEP = "━━━━━━━━━━━━━━━━━━"
G, R, B = "success", "danger", "primary"   # button colours: green / red / blue

HELP_INTRO = (
    "<b>📋 BOT COMMANDS</b>\n" + SEP + "\n"
    "Neeche se category chuno — har section me commands, usage aur example milega.\n\n"
    "👤 <b>User</b> – sab members ke liye\n"
    "🛡 <b>Moderation</b> – group admins / owner ke liye\n"
    "🧹 <b>Messages</b> – pin, delete, lock\n"
    "🎉 <b>Welcome</b> – welcome / goodbye setup\n"
    "⚙️ <b>Setup</b> – panel, settings, rules"
)

USER_PAGES = {
    "user": (
        "<b>👤 USER COMMANDS</b>\n" + SEP + "\n"
        "Ye commands har member use kar sakta hai.\n\n"
        "• /start — Bot start karo\n"
        "• /help — Commands menu\n"
        "• /id — Apna ID (reply karo to uska ID bhi)\n"
        "• /info — User ki info (reply / ID / @username)\n"
        "• /rules — Group ke rules\n"
        "• /report <i>reason</i> — Reply karke message admins ko report karo\n"
        "• /link — Group invite link\n"
        "• /staff — Group admins ki list"
    ),
    "mod": (
        "<b>🛡 MODERATION</b>  <i>(Group Admin / Owner)</i>\n" + SEP + "\n"
        "Target: member ke message ko <b>reply</b> karo, ya <code>user ID</code> / <code>@username</code> likho.\n\n"
        "<b>Actions</b>\n"
        "• /ban <i>reason</i> — Member ko ban karo\n"
        "• /unban <i>USER_ID</i> — Ban hatao\n"
        "• /kick — Group se nikalo (wapas join kar sakta hai)\n"
        "• /mute <i>30m reason</i> — Mute karo (time na likho to permanent)\n"
        "• /unmute — Mute hatao\n\n"
        "<b>Warnings</b>\n"
        "• /warn <i>reason</i> — Warning do (limit " + str(WARN_LIMIT) + " → auto " + WARN_ACTION + ")\n"
        "• /unwarn — Ek warning kam karo\n"
        "• /resetwarn — Saari warnings reset\n"
        "• /warnings — Warning count dekho\n\n"
        "<b>Staff</b>\n"
        "• /promote • /demote — Admin banao / hatao\n"
        "• /trust • /untrust — Trusted moderator\n"
        "• /notes <i>text</i> — Member par private admin note\n"
        "• /history — Member ki action history\n\n"
        "⏱ Time format: <code>30s</code> <code>5m</code> <code>2h</code> <code>1d</code>"
    ),
    "msg": (
        "<b>🧹 MESSAGES & GROUP CONTROL</b>  <i>(Group Admin / Owner)</i>\n" + SEP + "\n\n"
        "• /pin — Reply kiya message pin karo\n"
        "• /unpin — Unpin (reply = wahi message)\n"
        "• /del — Reply kiya message delete karo\n"
        "• /purge — Reply kiye message se yahan tak sab delete (max 200)\n"
        "• /lock — Group lock (sirf admins likh sakte hain)\n"
        "• /unlock — Group unlock\n"
        "• /protect — Message ko bot ke auto-delete se bachao\n"
        "• /unprotect • /protected — Protection hatao / list dekho\n"
        "• /gcbroadcast — Reply kiya content is group me bot se post karo"
    ),
    "wel": (
        "<b>🎉 WELCOME & GOODBYE</b>  <i>(Group Admin / Owner)</i>\n" + SEP + "\n\n"
        "<b>Welcome</b>\n"
        "• /welcome — Preview dekho\n"
        "• /setwelcometext <i>text</i> — Welcome text set karo\n"
        "• /setwelcome — Photo / video / gif ko reply karke media set karo\n"
        "• /welcomeon • /welcomeoff — ON / OFF\n"
        "• /resetwelcome — Default par wapas\n\n"
        "<b>Goodbye</b>\n"
        "• /setgoodbye <i>text</i> — Leave message set karo\n"
        "• /goodbyeon • /goodbyeoff — ON / OFF\n"
        "• /resetgoodbye — Default par wapas\n\n"
        "<b>Extra</b>\n"
        "• /setwelcomedel <i>5m</i> — Welcome kitni der baad delete ho\n"
        "• /cleanservice <i>on|off</i> — “X joined” service message hatao\n"
        "• /welcomehelp — Saare variables ki list"
    ),
    "set": (
        "<b>⚙️ SETUP & PANEL</b>  <i>(Group Admin / Owner)</i>\n" + SEP + "\n\n"
        "• /panel — Colored buttons wala group control panel\n"
        "• /settings — Current group settings\n"
        "• /setrules <i>text</i> — Group rules set karo\n\n"
        "<b>✅ Setup checklist</b>\n"
        "1. Mujhe group me add karo\n"
        "2. Admin banao (Delete, Ban, Pin, Invite rights)\n"
        "3. /panel se welcome / goodbye / lock control karo"
    ),
}

OWNER_PAGES = {
    "bc": (
        "<b>📢 BROADCAST</b>  <i>(Owner • bot DM)</i>\n" + SEP + "\n"
        "Content (text / photo / video / file) ko <b>reply</b> karke:\n\n"
        "• /broadcast — Sab connected groups me\n"
        "• /broadcast <code>3</code> — Sirf group #3 (number /groups se)\n"
        "• /broadcast <code>2,5</code> — Chune hue groups me\n"
        "• /07 — /broadcast ka shortcut"
    ),
    "ap": (
        "<b>📡 AUTOPOST GUIDE</b>  <i>(Owner • bot DM)</i>\n" + SEP + "\n"
        "Content ko <b>reply</b> karke:\n\n"
        "<b>Sab groups me</b>\n"
        "• /07auto <code>5m 0 Promo</code> — har 5 min, turant shuru, naam “Promo”\n"
        "• /addpost <code>2h 30s</code> — /07auto jaisa hi\n\n"
        "<b>Alag-alag group me</b>\n"
        "• /gcpost <code>3 5m 0</code> — group #3 me\n"
        "• /gcpost <code>2,5 10m</code> — group #2 aur #5 me\n"
        "(group number /groups me milta hai)\n\n"
        "<b>Manage</b>\n"
        "• /posts — List + colored buttons\n"
        "• /postinfo <code>ID</code> • /postnow <code>ID</code>\n"
        "• /startpost <code>ID|all</code> • /stoppost <code>ID|all</code>\n"
        "• /delpost <code>ID</code>\n"
        "• /setinterval <code>ID 3h</code> • /setdelay <code>ID 45s</code>\n"
        "• /posttarget <code>ID all</code> ya <code>ID -100123,-100456</code>\n"
        "• /postdelete <code>ID 10m</code> (<code>off</code>) • /postpin <code>ID on|off</code>\n"
        "• /postedit <code>ID</code> — naye content ko reply karke\n\n"
        "⏱ Time: <code>1s</code> <code>30s</code> <code>5m</code> <code>2h</code> <code>1d</code> <code>1h30m</code>\n"
        "Minimum gap: <b>" + fmt_duration(MIN_INTERVAL) + "</b>. Telegram ek group me lagbhag 20 msg/min allow karta hai, "
        "isliye bahut tez interval par flood-wait lag sakta hai."
    ),
    "gc": (
        "<b>🌐 GROUPS</b>  <i>(Owner • bot DM)</i>\n" + SEP + "\n\n"
        "• /groups — Connected groups ki numbered list + buttons\n"
        "• /admin — Owner control panel\n\n"
        "Group par tap karo → details, uske autoposts, aur ready-to-use commands."
    ),
}

WELCOME_HELP = (
    "<b>🎉 WELCOME / GOODBYE VARIABLES</b>\n\n"
    "<code>{first_name}</code> – pehla naam\n"
    "<code>{last_name}</code> – last naam\n"
    "<code>{full_name}</code> – poora naam\n"
    "<code>{mention}</code> – clickable naam\n"
    "<code>{username}</code> – @username\n"
    "<code>{user_id}</code> – user ID\n"
    "<code>{group_name}</code> – group ka naam\n"
    "<code>{member_count}</code> – total members\n"
    "<code>{date}</code> – aaj ki date\n"
    "<code>{time}</code> – abhi ka time\n\n"
    "<b>Commands:</b>\n"
    "/setwelcometext <i>text</i> (ya kisi message ko reply)\n"
    "/setwelcome – photo/video/gif ko reply karke media set\n"
    "/setgoodbye <i>text</i> – leave message\n"
    "/setwelcomedel 5m – message kitni der baad delete (0 = kabhi nahi, default = reset)\n"
    "/cleanservice on|off – 'X joined' service message delete\n"
    "/welcome – preview"
)

DEFAULT_WELCOME = (
    "✨ <b>WELCOME TO {group_name}</b> ✨\n\n"
    "👋 Namaste {mention}!\n"
    "🆔 <code>{user_id}</code>\n"
    "👥 Aap hamare <b>{member_count}</b> number ke member hain.\n\n"
    "📜 Rules padhne ke liye /rules use karein.\n"
    "🤝 Respect karein, enjoy karein!"
)
DEFAULT_GOODBYE = (
    "👋 <b>{full_name}</b> ne <b>{group_name}</b> chhod diya.\n"
    "🌸 Phir milenge, apna khayal rakhna!"
)
REMOVED_TEXT = "🚫 <b>{full_name}</b> ko admin ne <b>{group_name}</b> se remove kar diya."
BANNED_TEXT = "🔨 <b>{full_name}</b> ko <b>{group_name}</b> se ban kar diya gaya."


def render_template(tpl: str, user, chat, member_count) -> str:
    now = datetime.now(TZ)
    uname = f"@{user.username}" if getattr(user, "username", None) else esc(user.full_name)
    mapping = {
        "{first_name}": esc(user.first_name or "there"),
        "{last_name}": esc(getattr(user, "last_name", "") or ""),
        "{full_name}": esc(user.full_name),
        "{mention}": mention(user),
        "{username}": uname,
        "{user_id}": str(user.id),
        "{group_name}": esc(chat.title or "the group"),
        "{member_count}": str(member_count),
        "{date}": now.strftime("%d %b %Y"),
        "{time}": now.strftime("%I:%M %p"),
    }
    for key, val in mapping.items():
        tpl = tpl.replace(key, val)
    return tpl


def btn(text: str, data: Optional[str] = None, style: Optional[str] = None, url: Optional[str] = None):
    """Inline button. style: success (green) / danger (red) / primary (blue) / None (default)."""
    kw = {"text": text}
    if url:
        kw["url"] = url
    else:
        kw["callback_data"] = data
    if style:
        kw["style"] = style
    return InlineKeyboardButton(**kw)


def kb(rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=rows)


def add_url() -> str:
    return f"https://t.me/{ME.username}?startgroup=true" if ME and ME.username else "https://t.me/"


def add_button():
    return btn("➕ Add Me to a Group", style=G, url=add_url())


def public_menu() -> InlineKeyboardMarkup:
    return kb([[add_button()],
               [btn("📋 Bot Commands", "hc:menu", B)]])


def help_menu() -> InlineKeyboardMarkup:
    return kb([
        [btn("👤 User", "hc:user", B), btn("🛡 Moderation", "hc:mod", R)],
        [btn("🧹 Messages", "hc:msg", B), btn("🎉 Welcome", "hc:wel", G)],
        [btn("⚙️ Setup & Panel", "hc:set", B)],
        [add_button()]])


def help_back() -> InlineKeyboardMarkup:
    return kb([[btn("⬅️ Commands Menu", "hc:menu", B)], [add_button()]])


def owner_menu() -> InlineKeyboardMarkup:
    return kb([
        [add_button()],
        [btn("📊 Statistics", "owner_stats", B), btn("🌐 Groups", "ogl:0", B)],
        [btn("📢 Broadcast", "owner_broadcast_help", G), btn("📡 AutoPosts", "ap:list", G)],
        [btn("▶️ Start All Posts", "ap:startall", G), btn("⏸ Stop All Posts", "ap:stopall", R)],
        [btn("⚙️ Status", "owner_status", B), btn("📖 Commands", "owner_help", B)]])


def owner_cmd_menu() -> InlineKeyboardMarkup:
    return kb([
        [btn("📢 Broadcast", "oc:bc", G), btn("📡 AutoPost", "oc:ap", G)],
        [btn("🌐 Groups", "oc:gc", B)],
        [btn("👤 User & Group Commands", "hc:menu", B)],
        [btn("🏠 Panel", "owner_home", B)]])


def owner_cmd_back() -> InlineKeyboardMarkup:
    return kb([[btn("⬅️ Owner Commands", "owner_help", B), btn("🏠 Panel", "owner_home", B)]])


def back_menu() -> InlineKeyboardMarkup:
    return kb([[btn("⬅️ Back", "owner_home", B)]])


def group_panel_menu() -> InlineKeyboardMarkup:
    return kb([
        [btn("🎉 Welcome ON", "gp:welon", G), btn("🔕 Welcome OFF", "gp:weloff", R)],
        [btn("👋 Goodbye ON", "gp:byeon", G), btn("🔕 Goodbye OFF", "gp:byeoff", R)],
        [btn("🧹 Clean Service ON", "gp:clnon", G), btn("🚫 Clean OFF", "gp:clnoff", R)],
        [btn("🔒 Lock Group", "gp:lock", R), btn("🔓 Unlock Group", "gp:unlock", G)],
        [btn("📜 Rules", "gp:rules", B), btn("🔄 Refresh", "gp:refresh", B)],
        [btn("📋 All Commands", "hc:menu", B), btn("❌ Close", "gp:close")]])



# ════════════════════════════════════════════════════════════════
# START / HELP / BASIC COMMANDS
# ════════════════════════════════════════════════════════════════

@dp.message(CommandStart())
async def cmd_start(m: Message):
    if m.chat.type in GROUPS:
        await say(m, f"✅ <b>{esc(BRAND)}</b> active hai.\n/help se commands dekho, /panel se control karo.\n"
                     "⚠️ Poore features ke liye mujhe <b>admin</b> banao (delete, ban, pin rights ke saath).")
        return
    if m.from_user:
        await db.exec("INSERT OR IGNORE INTO bot_users VALUES(?,?)", (m.from_user.id, now_ts()))
    if m.from_user and is_owner(m.from_user.id):
        await m.answer(f"<b>{esc(BRAND)} • OWNER</b>\n{SEP}\nOwner controls neeche hain.", reply_markup=owner_menu())
    else:
        await m.answer(
            f"<b>{esc(BRAND)}</b>\n{SEP}\n"
            "Professional group management bot.\n\n"
            "✅ Moderation  •  Welcome / Goodbye  •  Rules  •  Reports\n\n"
            "➕ Mujhe apne group me add karo aur <b>admin</b> banao.\n"
            "📋 Saare commands dekhne ke liye <b>Bot Commands</b> dabao.",
            reply_markup=public_menu())


@dp.message(Command("help"))
async def cmd_help(m: Message):
    if m.chat.type not in GROUPS and m.from_user and is_owner(m.from_user.id):
        await m.answer("<b>📖 OWNER COMMANDS</b>\n" + SEP + "\nCategory chuno:", reply_markup=owner_cmd_menu())
        return
    await say(m, HELP_INTRO, reply_markup=help_menu())


@dp.callback_query(F.data.startswith("hc:"))
async def cb_help(c: CallbackQuery):
    key = c.data.split(":", 1)[1]
    if key == "menu":
        await safe_edit(c, HELP_INTRO, help_menu())
    elif key in USER_PAGES:
        await safe_edit(c, USER_PAGES[key], help_back())
    await safe_answer(c)


@dp.callback_query(F.data == "public_help")
async def cb_public_help(c: CallbackQuery):
    await safe_edit(c, HELP_INTRO, help_menu())
    await safe_answer(c)


@dp.message(Command("id"))
async def cmd_id(m: Message):
    lines = []
    if m.from_user:
        lines.append(f"👤 Your ID: <code>{m.from_user.id}</code>")
    r = m.reply_to_message
    if r and r.from_user:
        lines.append(f"🎯 Replied user ID: <code>{r.from_user.id}</code>")
    lines.append(f"💬 Chat ID: <code>{m.chat.id}</code>")
    await say(m, "\n".join(lines))


@dp.message(Command("info"))
async def cmd_info(m: Message, command: CommandObject):
    args = (command.args or "").split()
    t, _ = await resolve_target(m, args) if m.chat.type in GROUPS else (None, args)
    if t:
        uid, name = t.id, t.name
    else:
        uid, name = m.from_user.id, m.from_user.full_name
    lines = [f"<b>👤 User Info</b>", f"Name: {esc(name)}", f"ID: <code>{uid}</code>"]
    if m.from_user and uid == m.from_user.id and m.from_user.username:
        lines.append(f"Username: @{esc(m.from_user.username)}")
    elif t:
        row = await db.one("SELECT username FROM members WHERE chat_id=? AND user_id=?", (m.chat.id, uid))
        if row and row["username"]:
            lines.append(f"Username: @{esc(row['username'])}")
    if m.chat.type in GROUPS:
        with suppress(Exception):
            cm = await bot.get_chat_member(m.chat.id, uid)
            lines.append(f"Status: {esc(cm.status)}")
        w = await db.one("SELECT count FROM warnings WHERE chat_id=? AND user_id=?", (m.chat.id, uid))
        lines.append(f"Warnings: {w['count'] if w else 0}/{WARN_LIMIT}")
    await say(m, "\n".join(lines))


@dp.message(Command("link"))
async def cmd_link(m: Message):
    if m.chat.type not in GROUPS:
        await say(m, "⚠️ Ye command sirf group me chalta hai.")
        return
    try:
        chat = await bot.get_chat(m.chat.id)
        if chat.username:
            await say(m, f"🔗 https://t.me/{esc(chat.username)}")
            return
        link = await bot.export_chat_invite_link(m.chat.id)
        await say(m, f"🔗 {esc(link)}")
    except Exception:
        await say(m, "❌ Link nahi mil paya. Mujhe admin banao aur <b>Invite Users</b> permission do.")


@dp.message(Command("staff"))
async def cmd_staff(m: Message):
    if m.chat.type not in GROUPS:
        await say(m, "⚠️ Ye command sirf group me chalta hai.")
        return
    try:
        admins = await bot.get_chat_administrators(m.chat.id)
    except Exception:
        await say(m, "❌ Admin list nahi mil payi.")
        return
    lines = [f"• {mention(a.user)} — {'👑 owner' if a.status == 'creator' else '🛡 admin'}"
             for a in admins if not a.user.is_bot]
    await say(m, "<b>👮 Group Staff</b>\n" + ("\n".join(lines) or "None"))


@dp.message(Command("report"))
async def cmd_report(m: Message, command: CommandObject):
    if m.chat.type not in GROUPS:
        await say(m, "⚠️ Ye command sirf group me chalta hai.")
        return
    r = m.reply_to_message
    if not r or not r.from_user:
        await say(m, "↩️ Jis message ko report karna hai uspar reply karke <code>/report reason</code> likho.")
        return
    reason = esc(command.args or "No reason supplied")
    txt = (f"⚠️ <b>Report</b>\nGroup: {esc(m.chat.title)}\n"
           f"Reporter: {mention(m.from_user)} (<code>{m.from_user.id}</code>)\n"
           f"Target: {mention(r.from_user)} (<code>{r.from_user.id}</code>)\nReason: {reason}")
    if m.chat.username:
        txt += f"\n🔗 https://t.me/{m.chat.username}/{r.message_id}"
    delivered = 0
    with suppress(Exception):
        for a in await bot.get_chat_administrators(m.chat.id):
            if a.user.is_bot:
                continue
            with suppress(Exception):
                await bot.send_message(a.user.id, txt)
                delivered += 1
    await say(m, f"✅ Report admins ko bhej diya gaya ({delivered} ko deliver hua)." if delivered
              else "✅ Report note ho gaya. (Admins ne bot ko DM me start nahi kiya hai, isliye private delivery nahi hui.)")


@dp.message(Command("rules"))
async def cmd_rules(m: Message):
    if m.chat.type not in GROUPS:
        await say(m, "⚠️ Ye command sirf group me chalta hai.")
        return
    s = await get_settings(m.chat.id)
    await say(m, s["rules"] or "Rules abhi set nahi hain.", permanent=True)


@dp.message(Command("setrules"))
async def cmd_setrules(m: Message):
    if not await need_admin(m):
        return
    val = html_after_command(m)
    if not val and m.reply_to_message:
        val = m.reply_to_message.html_text or ""
    if not val:
        await say(m, "Usage: <code>/setrules Aapke rules</code> (ya kisi message ko reply karo)")
        return
    await set_setting(m.chat.id, rules=val)
    await say(m, "✅ Rules save ho gaye. /rules ka message permanent rehta hai.")


# ════════════════════════════════════════════════════════════════
# MODERATION
# ════════════════════════════════════════════════════════════════

def reason_text(rest: list) -> str:
    return " ".join(rest).strip()


@dp.message(Command("ban"))
async def cmd_ban(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, rest = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ke message ko reply karo ya <code>/ban USER_ID reason</code> likho.")
        return
    if not await guard_target(m, t):
        return
    reason = reason_text(rest)
    try:
        await bot.ban_chat_member(m.chat.id, t.id)
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "ban", reason)
        await say(m, f"🔨 {tlink(t)} ban ho gaya." + (f"\n📝 Reason: {esc(reason)}" if reason else ""))
    except Exception as e:
        await say(m, f"❌ Ban fail: {esc(e)}")


@dp.message(Command("unban"))
async def cmd_unban(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "Usage: <code>/unban USER_ID</code> (ya reply)")
        return
    try:
        await bot.unban_chat_member(m.chat.id, t.id, only_if_banned=True)
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "unban")
        await say(m, f"✅ {tlink(t)} unban ho gaya.")
    except Exception as e:
        await say(m, f"❌ Unban fail: {esc(e)}")


@dp.message(Command("kick"))
async def cmd_kick(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, rest = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ke message ko reply karo ya <code>/kick USER_ID</code> likho.")
        return
    if not await guard_target(m, t):
        return
    try:
        await bot.ban_chat_member(m.chat.id, t.id)
        await bot.unban_chat_member(m.chat.id, t.id)
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "kick", reason_text(rest))
        await say(m, f"👢 {tlink(t)} ko group se nikal diya.")
    except Exception as e:
        await say(m, f"❌ Kick fail: {esc(e)}")


@dp.message(Command("mute"))
async def cmd_mute(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, rest = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Reply karke <code>/mute 30m reason</code> likho. (time na likho to permanent)")
        return
    if not await guard_target(m, t):
        return
    secs = parse_duration(rest[0]) if rest else None
    if secs is not None:
        rest = rest[1:]
    reason = reason_text(rest)
    try:
        kw = {}
        if secs:
            kw["until_date"] = datetime.now(timezone.utc) + timedelta(seconds=secs)
        await bot.restrict_chat_member(m.chat.id, t.id, make_perms(False), **kw)
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "mute", f"{fmt_duration(secs) if secs else 'permanent'} {reason}".strip())
        await say(m, f"🔇 {tlink(t)} mute ({fmt_duration(secs) if secs else 'permanent'})." +
                  (f"\n📝 Reason: {esc(reason)}" if reason else ""))
    except Exception as e:
        await say(m, f"❌ Mute fail: {esc(e)}")


@dp.message(Command("unmute"))
async def cmd_unmute(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo ya <code>/unmute USER_ID</code> likho.")
        return
    try:
        await bot.restrict_chat_member(m.chat.id, t.id, make_perms(True))
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "unmute")
        await say(m, f"🔊 {tlink(t)} unmute ho gaya.")
    except Exception as e:
        await say(m, f"❌ Unmute fail: {esc(e)}")


@dp.message(Command("promote"))
async def cmd_promote(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo.")
        return
    try:
        await bot.promote_chat_member(
            m.chat.id, t.id, can_manage_chat=True, can_delete_messages=True, can_manage_video_chats=True,
            can_restrict_members=True, can_promote_members=False, can_change_info=False,
            can_invite_users=True, can_pin_messages=True)
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "promote")
        await say(m, f"⭐ {tlink(t)} ko limited admin rights mil gaye.")
    except Exception as e:
        await say(m, f"❌ Promote fail: {esc(e)}")


@dp.message(Command("demote"))
async def cmd_demote(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Admin ko reply karo.")
        return
    try:
        await bot.promote_chat_member(
            m.chat.id, t.id, can_manage_chat=False, can_delete_messages=False, can_manage_video_chats=False,
            can_restrict_members=False, can_promote_members=False, can_change_info=False,
            can_invite_users=False, can_pin_messages=False)
        await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "demote")
        await say(m, f"⬇️ {tlink(t)} ko demote kar diya.")
    except Exception as e:
        await say(m, f"❌ Demote fail: {esc(e)}")


@dp.message(Command("warn"))
async def cmd_warn(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, rest = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo ya <code>/warn USER_ID reason</code> likho.")
        return
    if not await guard_target(m, t):
        return
    reason = reason_text(rest)
    await db.exec("INSERT INTO warnings(chat_id,user_id,count) VALUES(?,?,1) "
                  "ON CONFLICT(chat_id,user_id) DO UPDATE SET count=count+1", (m.chat.id, t.id))
    count = (await db.one("SELECT count FROM warnings WHERE chat_id=? AND user_id=?", (m.chat.id, t.id)))["count"]
    await log_action(m.chat.id, m.from_user.id if m.from_user else 0, t.id, "warn", reason)
    text = f"⚠️ {tlink(t)}: warning <b>{count}/{WARN_LIMIT}</b>." + (f"\n📝 Reason: {esc(reason)}" if reason else "")
    if count >= WARN_LIMIT:
        try:
            if WARN_ACTION == "ban":
                await bot.ban_chat_member(m.chat.id, t.id)
            elif WARN_ACTION == "kick":
                await bot.ban_chat_member(m.chat.id, t.id)
                await bot.unban_chat_member(m.chat.id, t.id)
            else:
                await bot.restrict_chat_member(m.chat.id, t.id, make_perms(False))
            await db.exec("UPDATE warnings SET count=0 WHERE chat_id=? AND user_id=?", (m.chat.id, t.id))
            await log_action(m.chat.id, 0, t.id, f"auto-{WARN_ACTION}", "warn limit reached")
            text += f"\n🚨 Limit poora hua → auto <b>{WARN_ACTION}</b>."
        except Exception as e:
            text += f"\n❌ Auto-{WARN_ACTION} fail: {esc(e)}"
    await say(m, text)


@dp.message(Command("unwarn"))
async def cmd_unwarn(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo.")
        return
    await db.exec("UPDATE warnings SET count=MAX(0,count-1) WHERE chat_id=? AND user_id=?", (m.chat.id, t.id))
    await say(m, f"✅ {tlink(t)} ka ek warning hata diya.")


@dp.message(Command("resetwarn"))
async def cmd_resetwarn(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo.")
        return
    await db.exec("UPDATE warnings SET count=0 WHERE chat_id=? AND user_id=?", (m.chat.id, t.id))
    await say(m, f"✅ {tlink(t)} ke saare warnings reset.")


@dp.message(Command("warnings"))
async def cmd_warnings(m: Message, command: CommandObject):
    if m.chat.type not in GROUPS:
        await say(m, "⚠️ Ye command sirf group me chalta hai.")
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        t = Target(m.from_user.id, m.from_user.full_name)
    row = await db.one("SELECT count FROM warnings WHERE chat_id=? AND user_id=?", (m.chat.id, t.id))
    await say(m, f"📋 {tlink(t)}: <b>{row['count'] if row else 0}/{WARN_LIMIT}</b> warning(s).")


@dp.message(Command("pin"))
async def cmd_pin(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    if not m.reply_to_message:
        await say(m, "↩️ Jis message ko pin karna hai usko reply karo. (<code>/pin loud</code> = notification ke saath)")
        return
    loud = "loud" in (command.args or "").lower()
    try:
        await bot.pin_chat_message(m.chat.id, m.reply_to_message.message_id, disable_notification=not loud)
        await db.exec("INSERT OR IGNORE INTO protected_messages VALUES(?,?)", (m.chat.id, m.reply_to_message.message_id))
        await say(m, "📌 Pin ho gaya aur auto-delete se protected hai.")
    except Exception as e:
        await say(m, f"❌ Pin fail: {esc(e)}")


@dp.message(Command("unpin"))
async def cmd_unpin(m: Message):
    if not await need_admin(m):
        return
    try:
        if m.reply_to_message:
            await bot.unpin_chat_message(m.chat.id, m.reply_to_message.message_id)
        else:
            await bot.unpin_chat_message(m.chat.id)
        await say(m, "📍 Unpin ho gaya.")
    except Exception as e:
        await say(m, f"❌ Unpin fail: {esc(e)}")


@dp.message(Command("del"))
async def cmd_del(m: Message):
    if not await need_admin(m):
        return
    if not m.reply_to_message:
        await say(m, "↩️ Jis message ko delete karna hai usko reply karo.")
        return
    try:
        await bot.delete_message(m.chat.id, m.reply_to_message.message_id)
        with suppress(Exception):
            await m.delete()
    except Exception as e:
        await say(m, f"❌ Delete fail: {esc(e)}")


@dp.message(Command("purge"))
async def cmd_purge(m: Message):
    if not await need_admin(m):
        return
    if not m.reply_to_message:
        await say(m, "↩️ Jahan se delete shuru karna hai us message ko reply karke /purge likho. (max 200)")
        return
    ids = list(range(m.reply_to_message.message_id, m.message_id + 1))[:200]
    for i in range(0, len(ids), 100):
        chunk = ids[i:i + 100]
        try:
            await bot.delete_messages(m.chat.id, chunk)
        except Exception:
            for mid in chunk:
                with suppress(Exception):
                    await bot.delete_message(m.chat.id, mid)
    await say(m, f"🧹 Purge complete ({len(ids)} messages tak).")


@dp.message(Command("lock"))
async def cmd_lock(m: Message):
    if not await need_admin(m):
        return
    try:
        await bot.set_chat_permissions(m.chat.id, make_perms(False))
        await say(m, "🔒 Group lock ho gaya. Ab sirf admins message kar sakte hain.")
    except Exception as e:
        await say(m, f"❌ Lock fail: {esc(e)}")


@dp.message(Command("unlock"))
async def cmd_unlock(m: Message):
    if not await need_admin(m):
        return
    try:
        await bot.set_chat_permissions(m.chat.id, make_perms(True))
        await say(m, "🔓 Group unlock ho gaya.")
    except Exception as e:
        await say(m, f"❌ Unlock fail: {esc(e)}")


@dp.message(Command("protect"))
async def cmd_protect(m: Message):
    if not await need_admin(m):
        return
    if not m.reply_to_message:
        await say(m, "↩️ Jis message ko protect karna hai usko reply karo.")
        return
    await db.exec("INSERT OR IGNORE INTO protected_messages VALUES(?,?)", (m.chat.id, m.reply_to_message.message_id))
    await say(m, "🛡 Message auto-delete se protected hai.")


@dp.message(Command("unprotect"))
async def cmd_unprotect(m: Message):
    if not await need_admin(m):
        return
    if not m.reply_to_message:
        await say(m, "↩️ Protected message ko reply karo.")
        return
    await db.exec("DELETE FROM protected_messages WHERE chat_id=? AND message_id=?", (m.chat.id, m.reply_to_message.message_id))
    await say(m, "✅ Protection hata di.")


@dp.message(Command("protected"))
async def cmd_protected(m: Message):
    if not await need_admin(m):
        return
    rows = await db.all("SELECT message_id FROM protected_messages WHERE chat_id=? ORDER BY message_id DESC LIMIT 30", (m.chat.id,))
    await say(m, "🛡 <b>Protected message IDs:</b>\n" + ("\n".join(str(r[0]) for r in rows) if rows else "None"))


@dp.message(Command("history"))
async def cmd_history(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo.")
        return
    rows = await db.all("SELECT action,reason,created_at FROM action_logs WHERE chat_id=? AND target_id=? "
                        "ORDER BY created_at DESC LIMIT 15", (m.chat.id, t.id))
    body = "\n".join(f"{esc(r['created_at'])} — {esc(r['action'])} {esc(r['reason'])}" for r in rows) or "No history."
    await say(m, f"📜 <b>History: {tlink(t)}</b>\n{body}")


@dp.message(Command("notes"))
async def cmd_notes(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    args = (command.args or "").split()
    t, rest = await resolve_target(m, args)
    if not t:
        await say(m, "↩️ Member ko reply karo: <code>/notes aapka note</code>")
        return
    note = " ".join(rest).strip()
    if note:
        await db.exec("INSERT INTO notes VALUES(?,?,?,?)",
                      (m.chat.id, t.id, note, datetime.now(TZ).isoformat(timespec="seconds")))
    rows = await db.all("SELECT note,created_at FROM notes WHERE chat_id=? AND user_id=? ORDER BY created_at DESC LIMIT 10",
                        (m.chat.id, t.id))
    body = "\n".join(f"• {esc(r['created_at'])}: {esc(r['note'])}" for r in rows) or "No notes."
    await say(m, f"📝 <b>Admin notes: {tlink(t)}</b>\n{body}")


@dp.message(Command("trust"))
async def cmd_trust(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo.")
        return
    await db.exec("INSERT OR IGNORE INTO custom_mods VALUES(?,?)", (m.chat.id, t.id))
    await say(m, f"🤝 {tlink(t)} ab trusted moderator hai.")


@dp.message(Command("untrust"))
async def cmd_untrust(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    t, _ = await resolve_target(m, (command.args or "").split())
    if not t:
        await say(m, "↩️ Member ko reply karo.")
        return
    await db.exec("DELETE FROM custom_mods WHERE chat_id=? AND user_id=?", (m.chat.id, t.id))
    await say(m, f"✅ {tlink(t)} ka trusted moderator hata diya.")


@dp.message(Command("gcbroadcast"))
async def cmd_gcbroadcast(m: Message):
    if not await need_admin(m):
        return
    if not m.reply_to_message:
        await say(m, "↩️ Kisi text/photo/video ko reply karke /gcbroadcast likho.")
        return
    try:
        await m.reply_to_message.copy_to(m.chat.id)
        await say(m, "✅ Is group me broadcast ho gaya.")
    except Exception as e:
        await say(m, f"❌ Broadcast fail: {esc(e)}")


# ════════════════════════════════════════════════════════════════
# WELCOME / GOODBYE
# ════════════════════════════════════════════════════════════════

_SEEN_EVENTS: dict = {}


def duplicate_event(key, ttl: float = 25) -> bool:
    ts = now_ts()
    if len(_SEEN_EVENTS) > 3000:
        for k in [k for k, v in _SEEN_EVENTS.items() if ts - v > ttl]:
            _SEEN_EVENTS.pop(k, None)
    if ts - _SEEN_EVENTS.get(key, 0) < ttl:
        return True
    _SEEN_EVENTS[key] = ts
    return False


async def member_count(chat_id: int):
    try:
        return await bot.get_chat_member_count(chat_id)
    except Exception:
        return "?"


def cleanup_seconds(settings: dict) -> int:
    return WELCOME_DELETE if settings["welcome_del"] is None else int(settings["welcome_del"])


async def send_welcome(chat, user, preview_to: Optional[int] = None):
    s = await get_settings(chat.id)
    if not preview_to and not s["welcome_enabled"]:
        return
    count = await member_count(chat.id)
    text = render_template(s["welcome_text"] or DEFAULT_WELCOME, user, chat, count)
    target = preview_to or chat.id
    try:
        sent = await send_content(target, s["welcome_type"] or "text", s["welcome_file_id"], text)
    except Exception as e:
        log.warning("welcome send failed (%s), trying default", e)
        try:
            sent = await bot.send_message(target, render_template(DEFAULT_WELCOME, user, chat, count))
        except Exception as e2:
            log.warning("welcome default failed: %s", e2)
            return
    if not preview_to:
        await schedule_delete(chat.id, sent.message_id, cleanup_seconds(s))


async def send_goodbye(chat, user, kind: str = "left"):
    s = await get_settings(chat.id)
    if not s["goodbye_enabled"]:
        return
    count = await member_count(chat.id)
    if kind == "banned":
        tpl = BANNED_TEXT
    elif kind == "removed":
        tpl = REMOVED_TEXT
    else:
        tpl = s["goodbye_text"] or DEFAULT_GOODBYE
    try:
        sent = await bot.send_message(chat.id, render_template(tpl, user, chat, count))
        await schedule_delete(chat.id, sent.message_id, cleanup_seconds(s))
    except Exception as e:
        log.warning("goodbye failed: %s", e)


async def handle_join(chat, user, source: str):
    if user.is_bot or duplicate_event((chat.id, user.id, "join")):
        return
    await db.exec("INSERT INTO members(chat_id,user_id,username,first_name,active) VALUES(?,?,?,?,1) "
                  "ON CONFLICT(chat_id,user_id) DO UPDATE SET username=excluded.username, first_name=excluded.first_name, active=1",
                  (chat.id, user.id, user.username, user.first_name))
    await send_welcome(chat, user)


async def handle_leave(chat, user, actor, banned: bool = False):
    if user.is_bot or duplicate_event((chat.id, user.id, "leave")):
        return
    await db.exec("UPDATE members SET active=0 WHERE chat_id=? AND user_id=?", (chat.id, user.id))
    if banned:
        kind = "banned"
    elif actor and actor.id != user.id:
        kind = "removed"
    else:
        kind = "left"
    await send_goodbye(chat, user, kind)


@dp.message(F.new_chat_members)
async def on_new_members(m: Message):
    s = await get_settings(m.chat.id)
    if s["clean_service"]:
        with suppress(Exception):
            await m.delete()
    for u in m.new_chat_members:
        if ME and u.id == ME.id:
            continue
        await handle_join(m.chat, u, "service")


@dp.message(F.left_chat_member)
async def on_left_member(m: Message):
    s = await get_settings(m.chat.id)
    if s["clean_service"]:
        with suppress(Exception):
            await m.delete()
    u = m.left_chat_member
    if ME and u.id == ME.id:
        return
    await handle_leave(m.chat, u, m.from_user)


@dp.message(F.migrate_to_chat_id)
async def on_migrate(m: Message):
    await migrate_chat(m.chat.id, m.migrate_to_chat_id)


async def migrate_chat(old_id: int, new_id: int):
    with suppress(Exception):
        await db.exec("UPDATE OR REPLACE groups_db SET chat_id=? WHERE chat_id=?", (new_id, old_id))
        await db.exec("UPDATE OR REPLACE settings SET chat_id=? WHERE chat_id=?", (new_id, old_id))


def present(cm) -> bool:
    return cm.status in ("member", "administrator", "creator") or (cm.status == "restricted" and getattr(cm, "is_member", False))


@dp.chat_member()
async def on_chat_member(e: ChatMemberUpdated):
    if e.chat.type not in GROUPS:
        return
    old, new, user = e.old_chat_member, e.new_chat_member, e.new_chat_member.user
    if not present(old) and present(new):
        await handle_join(e.chat, user, "chat_member")
    elif present(old) and not present(new):
        await handle_leave(e.chat, user, e.from_user, banned=(new.status == "kicked"))


@dp.my_chat_member()
async def on_my_chat_member(e: ChatMemberUpdated):
    if e.chat.type not in GROUPS:
        return
    old, new = e.old_chat_member.status, e.new_chat_member.status
    if new in ("member", "administrator"):
        await db.exec("INSERT INTO groups_db(chat_id,title,active) VALUES(?,?,1) "
                      "ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title, active=1", (e.chat.id, e.chat.title or "Group"))
        if old in ("left", "kicked"):
            with suppress(Exception):
                await bot.send_message(
                    e.chat.id,
                    f"✅ <b>{esc(BRAND)}</b> add ho gaya!\n\n"
                    "Poore features ke liye mujhe <b>admin</b> banao (Delete, Ban, Pin, Invite rights).\n"
                    "Commands: /help  •  Panel: /panel")
        if old in ("left", "kicked"):
            for oid in OWNER_IDS:
                with suppress(Exception):
                    await bot.send_message(oid, f"🆕 <b>New group connected</b>\n{esc(e.chat.title)}\n<code>{e.chat.id}</code>")
    elif new in ("left", "kicked"):
        await db.exec("UPDATE groups_db SET active=0 WHERE chat_id=?", (e.chat.id,))


@dp.message(Command("welcome"))
async def cmd_welcome(m: Message):
    if not await need_admin(m):
        return
    await send_welcome(m.chat, m.from_user, preview_to=m.chat.id)


@dp.message(Command("welcomehelp"))
async def cmd_welcomehelp(m: Message):
    await say(m, WELCOME_HELP)


@dp.message(Command("setwelcometext"))
async def cmd_setwelcometext(m: Message):
    if not await need_admin(m):
        return
    val = html_after_command(m)
    if not val and m.reply_to_message:
        val = m.reply_to_message.html_text or ""
    if not val:
        await say(m, "Usage: <code>/setwelcometext Welcome {mention} to {group_name}!</code>\nVariables: /welcomehelp")
        return
    await set_setting(m.chat.id, welcome_text=val)
    await say(m, "✅ Welcome text save ho gaya. /welcome se preview dekho. Variables: /welcomehelp")


@dp.message(Command("setwelcome"))
async def cmd_setwelcome(m: Message):
    if not await need_admin(m):
        return
    r = m.reply_to_message
    if not r:
        await say(m, "↩️ Photo/video/gif ko reply karke /setwelcome likho. (Text ke liye /setwelcometext)")
        return
    kind, fid = extract_media(r)
    if not fid:
        if r.html_text:
            await set_setting(m.chat.id, welcome_text=r.html_text)
            await say(m, "✅ Welcome text save ho gaya.")
        else:
            await say(m, "❌ Reply me photo, video, gif ya text hona chahiye.")
        return
    cols = {"welcome_file_id": fid, "welcome_type": kind}
    if r.caption:
        cols["welcome_text"] = r.html_text
    await set_setting(m.chat.id, **cols)
    await say(m, f"✅ Welcome {kind} save ho gaya." + (" Caption bhi text ban gaya." if r.caption else ""))


@dp.message(Command("welcomeon"))
async def cmd_welcomeon(m: Message):
    if not await need_admin(m):
        return
    await set_setting(m.chat.id, welcome_enabled=1)
    await say(m, "✅ Welcome message ON.")


@dp.message(Command("welcomeoff"))
async def cmd_welcomeoff(m: Message):
    if not await need_admin(m):
        return
    await set_setting(m.chat.id, welcome_enabled=0)
    await say(m, "🛑 Welcome message OFF.")


@dp.message(Command("resetwelcome"))
async def cmd_resetwelcome(m: Message):
    if not await need_admin(m):
        return
    await set_setting(m.chat.id, welcome_text=None, welcome_file_id=None, welcome_type=None)
    await say(m, "♻️ Welcome default par reset ho gaya.")


@dp.message(Command("setgoodbye"))
async def cmd_setgoodbye(m: Message):
    if not await need_admin(m):
        return
    val = html_after_command(m)
    if not val and m.reply_to_message:
        val = m.reply_to_message.html_text or ""
    if not val:
        await say(m, "Usage: <code>/setgoodbye {full_name} ne group chhod diya 😢</code>\nVariables: /welcomehelp")
        return
    await set_setting(m.chat.id, goodbye_text=val)
    await say(m, "✅ Goodbye text save ho gaya.")


@dp.message(Command("goodbyeon"))
async def cmd_goodbyeon(m: Message):
    if not await need_admin(m):
        return
    await set_setting(m.chat.id, goodbye_enabled=1)
    await say(m, "✅ Left/Removed message ON.")


@dp.message(Command("goodbyeoff"))
async def cmd_goodbyeoff(m: Message):
    if not await need_admin(m):
        return
    await set_setting(m.chat.id, goodbye_enabled=0)
    await say(m, "🛑 Left/Removed message OFF.")


@dp.message(Command("resetgoodbye"))
async def cmd_resetgoodbye(m: Message):
    if not await need_admin(m):
        return
    await set_setting(m.chat.id, goodbye_text=None)
    await say(m, "♻️ Goodbye default par reset ho gaya.")


@dp.message(Command("setwelcomedel"))
async def cmd_setwelcomedel(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    arg = (command.args or "").strip().lower()
    if arg == "default":
        await set_setting(m.chat.id, welcome_del=None)
        await say(m, f"♻️ Default ({fmt_duration(WELCOME_DELETE)}) par reset.")
        return
    secs = parse_duration(arg) if arg else None
    if secs is None:
        await say(m, "Usage: <code>/setwelcomedel 5m</code> (0 = kabhi delete nahi, default = reset)")
        return
    await set_setting(m.chat.id, welcome_del=secs)
    await say(m, "✅ Welcome/goodbye kabhi delete nahi honge." if secs == 0
              else f"✅ Welcome/goodbye {fmt_duration(secs)} baad delete honge.")


@dp.message(Command("cleanservice"))
async def cmd_cleanservice(m: Message, command: CommandObject):
    if not await need_admin(m):
        return
    arg = (command.args or "").strip().lower()
    if arg not in ("on", "off"):
        await say(m, "Usage: <code>/cleanservice on</code> ya <code>off</code>")
        return
    await set_setting(m.chat.id, clean_service=1 if arg == "on" else 0)
    await say(m, "✅ Join/leave service messages ab delete honge." if arg == "on"
              else "🛑 Service message cleanup OFF.")


@dp.message(Command("settings"))
async def cmd_settings(m: Message):
    if not await need_admin(m):
        return
    await say(m, "<b>⚙️ Group Settings</b>\n" + await settings_text(m.chat.id))


# ════════════════════════════════════════════════════════════════
# BROADCAST (owner)
# ════════════════════════════════════════════════════════════════

async def active_groups() -> list:
    return await db.all("SELECT chat_id,title FROM groups_db WHERE active=1 ORDER BY lower(title), chat_id")


async def group_index(chat_id: int) -> Optional[int]:
    for i, g in enumerate(await active_groups(), 1):
        if g["chat_id"] == chat_id:
            return i
    return None


async def resolve_groups(spec: str):
    """'' / 'all' -> every active group.  '3' / '2,5' -> list numbers (from /groups).
    '-100123' -> chat ids.  Returns list of chat ids, or None when something is invalid."""
    spec = (spec or "").strip().lower()
    groups = await active_groups()
    if spec in ("", "all"):
        return [g["chat_id"] for g in groups]
    ids = []
    for tok in spec.split(","):
        tok = tok.strip()
        if not tok.lstrip("-").isdigit():
            return None
        n = int(tok)
        if n < 0:
            if not any(g["chat_id"] == n for g in groups):
                return None
            ids.append(n)
        else:
            if not 1 <= n <= len(groups):
                return None
            ids.append(groups[n - 1]["chat_id"])
    return list(dict.fromkeys(ids)) or None


async def do_broadcast(m: Message, targets: list):
    src = m.reply_to_message
    status = await m.reply(f"📢 Broadcast shuru… ({len(targets)} group{'s' if len(targets) != 1 else ''})")
    sent = failed = 0
    for cid in targets:
        try:
            try:
                await src.copy_to(cid)
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after + 1)
                await src.copy_to(cid)
            sent += 1
        except TelegramMigrateToChat as e:
            await migrate_chat(cid, e.migrate_to_chat_id)
            failed += 1
        except (TelegramForbiddenError, TelegramBadRequest):
            failed += 1
            await db.exec("UPDATE groups_db SET active=0 WHERE chat_id=?", (cid,))
        except Exception:
            failed += 1
        await asyncio.sleep(SEND_DELAY)
    with suppress(Exception):
        await status.edit_text(f"✅ <b>Broadcast complete</b>\nSent: {sent}\nFailed: {failed}")


@dp.message(Command("broadcast", "07"))
async def cmd_broadcast(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    if not m.reply_to_message:
        await m.answer("↩️ Content ko reply karke likho:\n"
                       "<code>/broadcast</code> — sab groups\n"
                       "<code>/broadcast 3</code> — sirf group #3\n"
                       "<code>/broadcast 2,5</code> — chune hue groups\n\nList: /groups")
        return
    args = (command.args or "").split()
    targets = await resolve_groups(args[0] if args else "")
    if targets is None:
        await m.answer("❌ Group number / ID galat hai. Sahi list ke liye /groups dekho.")
        return
    if not targets:
        await m.answer("Abhi koi connected group nahi hai.")
        return
    await do_broadcast(m, targets)


# ───────── groups list (owner) ─────────

GROUPS_PER_PAGE = 8


async def render_groups(page: int = 0):
    rows = await active_groups()
    pages = max(1, (len(rows) + GROUPS_PER_PAGE - 1) // GROUPS_PER_PAGE)
    page = min(max(page, 0), pages - 1)
    start = page * GROUPS_PER_PAGE
    chunk = rows[start:start + GROUPS_PER_PAGE]
    head = f"🌐 <b>Connected Groups</b> — {len(rows)} total"
    if not rows:
        return head + "\n\nAbhi koi group connected nahi hai. Mujhe kisi group me add karke admin banao.", \
            kb([[btn("⬅️ Back", "owner_home", B)]])
    lines = [head + f"  (page {page + 1}/{pages})\n"]
    buttons = []
    for i, g in enumerate(chunk, start + 1):
        lines.append(f"<b>{i}.</b> {esc(g['title'])}  <code>{g['chat_id']}</code>")
        buttons.append([btn(f"{i}. {(g['title'] or 'Group')[:34]}", f"og:{g['chat_id']}", B)])
    nav = []
    if page > 0:
        nav.append(btn("◀️ Prev", f"ogl:{page - 1}", B))
    if page < pages - 1:
        nav.append(btn("Next ▶️", f"ogl:{page + 1}", B))
    if nav:
        buttons.append(nav)
    buttons.append([btn("⬅️ Back", "owner_home", B)])
    lines.append("\nGroup par tap karo → details & autoposts.")
    return "\n".join(lines), kb(buttons)


async def render_group_detail(chat_id: int):
    g = await db.one("SELECT title FROM groups_db WHERE chat_id=?", (chat_id,))
    if not g:
        return "Group nahi mila.", kb([[btn("⬅️ Groups", "ogl:0", B)]])
    idx = await group_index(chat_id) or "?"
    members = (await db.one("SELECT COUNT(*) c FROM members WHERE chat_id=? AND active=1", (chat_id,)))["c"]
    posts = [r for r in await db.all("SELECT target,enabled FROM autoposts")
             if r["target"] == "all" or str(chat_id) in r["target"].split(",")]
    live = sum(1 for r in posts if r["enabled"])
    text = (f"🌐 <b>{esc(g['title'])}</b>\n{SEP}\n"
            f"Number: <b>#{idx}</b>\nID: <code>{chat_id}</code>\n"
            f"Tracked members: {members}\n"
            f"AutoPosts: {live} active / {len(posts)} total\n\n"
            f"<b>Is group ke liye (content ko reply karke):</b>\n"
            f"• AutoPost: <code>/gcpost {idx} 5m 0</code>\n"
            f"• Broadcast: <code>/broadcast {idx}</code>")
    return text, kb([[btn("📡 AutoPosts here", f"ap:glist:{chat_id}", G)],
                     [btn("⬅️ Groups", "ogl:0", B)]])


@dp.message(Command("groups", "gclist"))
async def cmd_groups(m: Message):
    if not await need_owner_dm(m):
        return
    text, markup = await render_groups(0)
    await m.answer(text, reply_markup=markup)


# ════════════════════════════════════════════════════════════════
# AUTOPOST (multiple, with interval + start delay)
# ════════════════════════════════════════════════════════════════

def parse_post_id(args: list) -> Optional[int]:
    if args and args[0].lstrip("#").isdigit():
        return int(args[0].lstrip("#"))
    return None


async def get_post(pid: Optional[int]):
    if pid is None:
        return None
    return await db.one("SELECT * FROM autoposts WHERE id=?", (pid,))


def describe_post(p, detailed: bool = False) -> str:
    now = now_ts()
    state = "🟢 ON" if p["enabled"] else "⏸ PAUSED"
    nxt = f" • next {fmt_duration(max(0, p['next_run'] - now))}" if p["enabled"] else ""
    tgt = "all groups" if p["target"] == "all" else f"{len(p['target'].split(','))} group(s)"
    head = f"<b>#{p['id']}</b> {state} • {esc(p['kind'])} • every {fmt_duration(p['interval_sec'])}{nxt}"
    if not detailed:
        return head + f" • {tgt} • sent {p['sent_count']}"
    extra = [
        head,
        f"Name: {esc(p['name'] or '-')}",
        f"Start delay: {fmt_duration(p['delay_sec'])}",
        f"Target: {tgt}" + ("" if p["target"] == "all" else f" (<code>{esc(p['target'])}</code>)"),
        f"Auto-delete after: {fmt_duration(p['delete_after']) if p['delete_after'] else 'off'}",
        f"Pin: {'on' if p['pin'] else 'off'}",
        f"Total sent: {p['sent_count']}",
    ]
    if p["last_sent"]:
        extra.append(f"Last sent: {datetime.fromtimestamp(p['last_sent'], TZ).strftime('%d %b %H:%M:%S')}")
    return "\n".join(extra)


async def render_posts(chat: Optional[int] = None):
    """Autopost list with coloured buttons. chat=None -> all posts, else posts that reach that group."""
    rows = await db.all("SELECT * FROM autoposts ORDER BY id LIMIT 100")
    if chat is not None:
        rows = [r for r in rows if r["target"] == "all" or str(chat) in r["target"].split(",")]
    rows = rows[:15]
    sfx = f":{chat}" if chat is not None else ""
    back = btn("⬅️ Back", f"og:{chat}" if chat is not None else "owner_home", B)
    refresh = btn("🔄 Refresh", f"ap:glist:{chat}" if chat is not None else "ap:list", B)
    if chat is None:
        title = "📡 <b>AutoPosts</b>"
        empty_hint = ("Content ko reply karke likho:\n<code>/07auto 5m 0</code> — sab groups\n"
                      "<code>/gcpost 3 5m 0</code> — sirf group #3")
    else:
        g = await db.one("SELECT title FROM groups_db WHERE chat_id=?", (chat,))
        idx = await group_index(chat) or "?"
        title = f"📡 <b>AutoPosts • {esc(g['title'] if g else chat)}</b>"
        empty_hint = f"Content ko reply karke likho:\n<code>/gcpost {idx} 5m 0</code>"
    if not rows:
        extra = [[btn("📖 Guide", "ap:guide", B)]]
        return (f"{title}\n\nAbhi koi autopost nahi hai.\n\n{empty_hint}",
                kb(extra + [[back, refresh]]))
    lines = [title + "\n"] + [describe_post(r) for r in rows]
    buttons = []
    for r in rows:
        buttons.append([
            btn(("⏸ Stop" if r["enabled"] else "▶️ Start") + f" #{r['id']}", f"ap:toggle:{r['id']}{sfx}",
                R if r["enabled"] else G),
            btn("🚀 Now", f"ap:now:{r['id']}{sfx}", B),
            btn("👁", f"ap:view:{r['id']}{sfx}", B),
            btn("🗑", f"ap:del:{r['id']}{sfx}", R),
        ])
    if chat is None:
        buttons.append([btn("▶️ Start All", "ap:startall", G), btn("⏸ Stop All", "ap:stopall", R)])
    buttons.append([btn("📖 Guide", "ap:guide", B)])
    buttons.append([back, refresh])
    return "\n".join(lines), kb(buttons)


@dp.message(Command("postshelp", "autopost"))
async def cmd_postshelp(m: Message):
    if not await need_owner_dm(m):
        return
    await m.answer(OWNER_PAGES["ap"])


async def _create_post(m: Message, args: list, targets: Optional[list]):
    """args = [interval, delay?, name...]. targets None = all connected groups."""
    src = m.reply_to_message
    kind, fid, text = extract_content(src)
    if kind == "text" and not text.strip():
        await m.answer("❌ Is message me text/photo/video/file kuch nahi mila.")
        return
    interval = parse_duration(args[0])
    if interval is None or interval < MIN_INTERVAL or interval > 30 * 86400:
        await m.answer(f"❌ Interval galat hai. Minimum <b>{fmt_duration(MIN_INTERVAL)}</b>, maximum 30d.\n"
                       "Example: <code>1s 30s 5m 2h 1d</code>")
        return
    delay = 10
    if len(args) > 1:
        delay = parse_duration(args[1])
        if delay is None or delay > 30 * 86400:
            await m.answer("❌ Delay galat hai. Example: <code>30s</code>, <code>5m</code>, <code>0</code>")
            return
    name = " ".join(args[2:])[:40] or None
    target = "all" if targets is None else ",".join(str(t) for t in targets)
    ts = now_ts()
    cur = await db.exec(
        "INSERT INTO autoposts(name,kind,file_id,text,interval_sec,delay_sec,enabled,next_run,created_at,target) "
        "VALUES(?,?,?,?,?,?,1,?,?,?)",
        (name, kind, fid, text, interval, delay, ts + delay, ts, target))
    where = "sab connected groups" if targets is None else f"{len(targets)} chune hue group(s)"
    await m.answer(f"✅ <b>AutoPost #{cur.lastrowid} add ho gaya!</b>\n"
                   f"⏱ Har <b>{fmt_duration(interval)}</b> me\n"
                   f"🚀 Pehli post <b>{fmt_duration(delay)}</b> baad\n"
                   f"🎯 Target: {where}\n\nManage: /posts")


@dp.message(Command("addpost", "07auto"))
async def cmd_addpost(m: Message, command: CommandObject):
    """Add an autopost to ALL connected groups."""
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    if not m.reply_to_message or not args:
        await m.answer("↩️ Content ko reply karke likho:\n<code>/07auto 5m 0 Promo</code>\n"
                       "(5m = har 5 min, 0 = turant shuru, Promo = naam)\n"
                       "<code>/07auto 1s</code> — har 1 second\n\nGuide: /postshelp")
        return
    await _create_post(m, args, None)


@dp.message(Command("gcpost"))
async def cmd_gcpost(m: Message, command: CommandObject):
    """Add an autopost to selected group(s): /gcpost <group no|id[,..]> <interval> [delay] [name]."""
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    if not m.reply_to_message or len(args) < 2:
        await m.answer("↩️ Content ko reply karke likho:\n<code>/gcpost 3 5m 0</code> — group #3 me\n"
                       "<code>/gcpost 2,5 10m</code> — group #2 aur #5 me\n"
                       "<code>/gcpost -100123456 1h</code> — chat ID se\n\nGroup numbers: /groups")
        return
    targets = None if args[0].lower() == "all" else await resolve_groups(args[0])
    if targets is None and args[0].lower() != "all":
        await m.answer("❌ Group number / ID galat hai. Sahi list ke liye /groups dekho.")
        return
    if targets is not None and not targets:
        await m.answer("Abhi koi connected group nahi hai.")
        return
    await _create_post(m, args[1:], targets)


@dp.message(Command("posts"))
async def cmd_posts(m: Message):
    if not await need_owner_dm(m):
        return
    text, kb = await render_posts()
    await m.answer(text, reply_markup=kb)


@dp.message(Command("postinfo"))
async def cmd_postinfo(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    p = await get_post(parse_post_id((command.args or "").split()))
    if not p:
        await m.answer("Usage: <code>/postinfo ID</code> (ID /posts me dekho)")
        return
    with suppress(Exception):
        await send_content(m.chat.id, p["kind"], p["file_id"], p["text"])
    await m.answer(describe_post(p, detailed=True))


async def _bulk_or_single(m: Message, arg: str, enable: bool):
    arg = (arg or "").strip().lower()
    if arg == "all":
        if enable:
            await db.exec("UPDATE autoposts SET enabled=1, next_run=? + delay_sec", (now_ts(),))
        else:
            await db.exec("UPDATE autoposts SET enabled=0")
        await m.answer("▶️ Saare autoposts start (delay ke baad)." if enable else "⏸ Saare autoposts pause.")
        return
    p = await get_post(parse_post_id(arg.split()))
    if not p:
        await m.answer(f"Usage: <code>/{'startpost' if enable else 'stoppost'} ID</code> ya <code>all</code>")
        return
    if enable:
        await db.exec("UPDATE autoposts SET enabled=1, next_run=? WHERE id=?", (now_ts() + p["delay_sec"], p["id"]))
        await m.answer(f"▶️ AutoPost #{p['id']} start. Pehli post {fmt_duration(p['delay_sec'])} baad.")
    else:
        await db.exec("UPDATE autoposts SET enabled=0 WHERE id=?", (p["id"],))
        await m.answer(f"⏸ AutoPost #{p['id']} pause.")


@dp.message(Command("startpost", "autopost_on"))
async def cmd_startpost(m: Message, command: CommandObject):
    if await need_owner_dm(m):
        legacy = bool(m.text and m.text.lower().startswith("/autopost_on"))
        await _bulk_or_single(m, "all" if legacy else command.args, True)


@dp.message(Command("stoppost", "autopost_off"))
async def cmd_stoppost(m: Message, command: CommandObject):
    if await need_owner_dm(m):
        legacy = bool(m.text and m.text.lower().startswith("/autopost_off"))
        await _bulk_or_single(m, "all" if legacy else command.args, False)


@dp.message(Command("delpost"))
async def cmd_delpost(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    p = await get_post(parse_post_id((command.args or "").split()))
    if not p:
        await m.answer("Usage: <code>/delpost ID</code>")
        return
    await db.exec("DELETE FROM autoposts WHERE id=?", (p["id"],))
    await m.answer(f"🗑 AutoPost #{p['id']} delete ho gaya.")


@dp.message(Command("setinterval"))
async def cmd_setinterval(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    p = await get_post(parse_post_id(args))
    secs = parse_duration(args[1]) if len(args) > 1 else None
    if not p or secs is None or secs < MIN_INTERVAL or secs > 30 * 86400:
        await m.answer(f"Usage: <code>/setinterval ID 2h</code> (min {fmt_duration(MIN_INTERVAL)}, max 30d)")
        return
    await db.exec("UPDATE autoposts SET interval_sec=?, next_run=MIN(next_run, ?) WHERE id=?",
                  (secs, now_ts() + secs, p["id"]))
    await m.answer(f"✅ AutoPost #{p['id']}: ab har {fmt_duration(secs)} me.")


@dp.message(Command("setdelay"))
async def cmd_setdelay(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    p = await get_post(parse_post_id(args))
    secs = parse_duration(args[1]) if len(args) > 1 else None
    if not p or secs is None or secs > 30 * 86400:
        await m.answer("Usage: <code>/setdelay ID 45s</code> (0 = turant)")
        return
    if p["enabled"]:
        await db.exec("UPDATE autoposts SET delay_sec=?, next_run=? WHERE id=?", (secs, now_ts() + secs, p["id"]))
        await m.answer(f"✅ AutoPost #{p['id']}: pehli post ab {fmt_duration(secs)} baad jayegi.")
    else:
        await db.exec("UPDATE autoposts SET delay_sec=? WHERE id=?", (secs, p["id"]))
        await m.answer(f"✅ AutoPost #{p['id']}: start delay {fmt_duration(secs)}. /startpost {p['id']} se start karo.")


@dp.message(Command("posttarget"))
async def cmd_posttarget(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    p = await get_post(parse_post_id(args))
    if not p or len(args) < 2:
        await m.answer("Usage:\n<code>/posttarget ID all</code>\n<code>/posttarget ID -100123,-100456</code>\n(Group IDs ke liye group me /id use karo)")
        return
    raw = "".join(args[1:]).lower()
    if raw == "all":
        target = "all"
    else:
        ids = [x for x in raw.split(",") if x]
        if not ids or not all(x.lstrip("-").isdigit() for x in ids):
            await m.answer("❌ Group IDs sirf numbers hone chahiye, comma se alag.")
            return
        target = ",".join(ids)
    await db.exec("UPDATE autoposts SET target=? WHERE id=?", (target, p["id"]))
    await m.answer(f"✅ AutoPost #{p['id']} target: {'sab groups' if target == 'all' else target}")


@dp.message(Command("postdelete"))
async def cmd_postdelete(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    p = await get_post(parse_post_id(args))
    if not p or len(args) < 2:
        await m.answer("Usage: <code>/postdelete ID 10m</code> (ya <code>off</code>)")
        return
    secs = 0 if args[1].lower() == "off" else parse_duration(args[1])
    if secs is None:
        await m.answer("❌ Time galat hai. Example: <code>10m</code>")
        return
    await db.exec("UPDATE autoposts SET delete_after=? WHERE id=?", (secs, p["id"]))
    await m.answer(f"✅ AutoPost #{p['id']}: " + (f"har post {fmt_duration(secs)} baad delete hogi." if secs else "auto-delete band."))


@dp.message(Command("postpin"))
async def cmd_postpin(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    args = (command.args or "").split()
    p = await get_post(parse_post_id(args))
    if not p or len(args) < 2 or args[1].lower() not in ("on", "off"):
        await m.answer("Usage: <code>/postpin ID on</code> ya <code>off</code>")
        return
    await db.exec("UPDATE autoposts SET pin=? WHERE id=?", (1 if args[1].lower() == "on" else 0, p["id"]))
    await m.answer(f"✅ AutoPost #{p['id']}: pin {args[1].lower()}.")


@dp.message(Command("postedit"))
async def cmd_postedit(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    p = await get_post(parse_post_id((command.args or "").split()))
    src = m.reply_to_message
    if not p or not src:
        await m.answer("Usage: naye content ko reply karke <code>/postedit ID</code>")
        return
    kind, fid, text = extract_content(src)
    if kind == "text" and not text.strip():
        await m.answer("❌ Is message me content nahi mila.")
        return
    await db.exec("UPDATE autoposts SET kind=?, file_id=?, text=? WHERE id=?", (kind, fid, text, p["id"]))
    await m.answer(f"✅ AutoPost #{p['id']} ka content update ho gaya.")


@dp.message(Command("postnow"))
async def cmd_postnow(m: Message, command: CommandObject):
    if not await need_owner_dm(m):
        return
    p = await get_post(parse_post_id((command.args or "").split()))
    if not p:
        await m.answer("Usage: <code>/postnow ID</code>")
        return
    spawn(send_post(p["id"]))
    await m.answer(f"🚀 AutoPost #{p['id']} abhi bhej raha hoon…")


# ───────── sender + scheduler ─────────

async def post_targets(p) -> list:
    if p["target"] == "all":
        return [r["chat_id"] for r in await db.all("SELECT chat_id FROM groups_db WHERE active=1")]
    return [int(x) for x in p["target"].split(",") if x.strip().lstrip("-").isdigit()]


async def deliver(chat_id: int, p, retry: bool = True) -> bool:
    try:
        sent = await send_content(chat_id, p["kind"], p["file_id"], p["text"])
    except TelegramRetryAfter as e:
        if retry:
            await asyncio.sleep(min(e.retry_after + 1, 60))
            return await deliver(chat_id, p, False)
        return False
    except TelegramMigrateToChat as e:
        await migrate_chat(chat_id, e.migrate_to_chat_id)
        return await deliver(e.migrate_to_chat_id, p, False) if retry else False
    except TelegramForbiddenError:
        await db.exec("UPDATE groups_db SET active=0 WHERE chat_id=?", (chat_id,))
        return False
    except TelegramBadRequest as e:
        if "chat not found" in str(e).lower():
            await db.exec("UPDATE groups_db SET active=0 WHERE chat_id=?", (chat_id,))
        else:
            log.warning("AutoPost #%s -> %s failed: %s", p["id"], chat_id, e)
        return False
    except Exception as e:
        log.warning("AutoPost #%s -> %s error: %s", p["id"], chat_id, e)
        return False
    if p["delete_after"]:
        await schedule_delete(chat_id, sent.message_id, p["delete_after"])
    if p["pin"]:
        with suppress(Exception):
            await bot.pin_chat_message(chat_id, sent.message_id, disable_notification=True)
    return True


async def send_post(pid: int):
    if pid in INFLIGHT:
        return
    INFLIGHT.add(pid)
    try:
        p = await get_post(pid)
        if not p:
            return
        sem = asyncio.Semaphore(8)

        async def one(cid: int) -> bool:
            async with sem:
                ok = await deliver(cid, p)
                await asyncio.sleep(SEND_DELAY)
                return ok

        results = await asyncio.gather(*(one(cid) for cid in await post_targets(p)), return_exceptions=True)
        ok = sum(1 for r in results if r is True)
        await db.exec("UPDATE autoposts SET last_sent=?, sent_count=sent_count+? WHERE id=?", (now_ts(), ok, pid))
        log.debug("AutoPost #%s delivered to %s group(s)", pid, ok)
    except Exception as e:
        log.exception("send_post %s failed: %s", pid, e)
    finally:
        INFLIGHT.discard(pid)


async def run_due_posts():
    now = now_ts()
    for r in await db.all("SELECT id,interval_sec FROM autoposts WHERE enabled=1 AND next_run<=?", (now,)):
        if r["id"] in INFLIGHT:
            continue
        await db.exec("UPDATE autoposts SET next_run=? WHERE id=?", (now + r["interval_sec"], r["id"]))
        spawn(send_post(r["id"]))


async def run_due_deletes():
    rows = await db.all("SELECT chat_id,message_id FROM pending_deletes WHERE delete_at<=? LIMIT 100", (now_ts(),))
    for r in rows:
        prot = await db.one("SELECT 1 FROM protected_messages WHERE chat_id=? AND message_id=?", (r["chat_id"], r["message_id"]))
        if not prot:
            with suppress(Exception):
                await bot.delete_message(r["chat_id"], r["message_id"])
        await db.exec("DELETE FROM pending_deletes WHERE chat_id=? AND message_id=?", (r["chat_id"], r["message_id"]))


async def scheduler():
    log.info("Scheduler started (tick %.1fs)", TICK)
    while True:
        try:
            await run_due_posts()
            await run_due_deletes()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("scheduler error: %s", e)
        await asyncio.sleep(TICK)


# ════════════════════════════════════════════════════════════════
# OWNER PANEL (callbacks)
# ════════════════════════════════════════════════════════════════

@dp.message(Command("admin"))
async def cmd_admin(m: Message):
    if not await need_owner_dm(m):
        return
    await m.answer(f"<b>{esc(BRAND)} • OWNER CONTROL</b>\n{SEP}", reply_markup=owner_menu())


@dp.callback_query(F.data.startswith("owner_"))
async def cb_owner(c: CallbackQuery):
    if not c.from_user or not is_owner(c.from_user.id):
        await safe_answer(c)  # silent for non-owners
        return
    d = c.data
    if d == "owner_home":
        await safe_edit(c, f"<b>{esc(BRAND)} • OWNER CONTROL</b>\n{SEP}", owner_menu())
    elif d == "owner_stats":
        ng = (await db.one("SELECT COUNT(*) c FROM groups_db WHERE active=1"))["c"]
        nm = (await db.one("SELECT COUNT(DISTINCT user_id) c FROM members"))["c"]
        nu = (await db.one("SELECT COUNT(*) c FROM bot_users"))["c"]
        npost = (await db.one("SELECT COUNT(*) c FROM autoposts WHERE enabled=1"))["c"]
        await safe_edit(c, f"📊 <b>Stats</b>\n{SEP}\nGroups: {ng}\nTracked members: {nm}\n"
                           f"Bot DM users: {nu}\nActive autoposts: {npost}", back_menu())
    elif d == "owner_broadcast_help":
        await safe_edit(c, OWNER_PAGES["bc"], kb([[btn("🌐 Groups", "ogl:0", B)],
                                                  [btn("⬅️ Back", "owner_home", B)]]))
    elif d == "owner_status":
        await safe_edit(c, (
            f"⚙️ <b>Status: Online 🟢</b>\n{SEP}\n"
            f"Uptime: {fmt_duration(now_ts() - STARTED_AT)}\n"
            f"Auto-delete (replies): {fmt_duration(AUTO_DELETE) if AUTO_DELETE else 'off'}\n"
            f"Welcome auto-delete: {fmt_duration(WELCOME_DELETE) if WELCOME_DELETE else 'off'}\n"
            f"Warn: {WARN_LIMIT} → {WARN_ACTION}\n"
            f"Min autopost gap: {fmt_duration(MIN_INTERVAL)}\n"
            f"Scheduler tick: {TICK:g}s"), back_menu())
    elif d == "owner_help":
        await safe_edit(c, "<b>📖 OWNER COMMANDS</b>\n" + SEP + "\nCategory chuno:", owner_cmd_menu())
    await safe_answer(c)


@dp.callback_query(F.data.startswith("oc:"))
async def cb_owner_cmds(c: CallbackQuery):
    if not c.from_user or not is_owner(c.from_user.id):
        await safe_answer(c)
        return
    page = OWNER_PAGES.get(c.data.split(":", 1)[1])
    if page:
        await safe_edit(c, page, owner_cmd_back())
    await safe_answer(c)


@dp.callback_query(F.data.startswith(("ogl:", "og:")))
async def cb_owner_groups(c: CallbackQuery):
    if not c.from_user or not is_owner(c.from_user.id):
        await safe_answer(c)
        return
    kind, _, val = c.data.partition(":")
    try:
        num = int(val)
    except ValueError:
        await safe_answer(c)
        return
    if kind == "ogl":
        text, markup = await render_groups(num)
    else:
        text, markup = await render_group_detail(num)
    await safe_edit(c, text, markup)
    await safe_answer(c)


@dp.callback_query(F.data.startswith("ap:"))
async def cb_autopost(c: CallbackQuery):
    if not c.from_user or not is_owner(c.from_user.id):
        await safe_answer(c)
        return
    parts = c.data.split(":")
    action = parts[1]
    pid = chat = None
    try:
        if action == "glist":
            chat = int(parts[2])
        else:
            if len(parts) > 2 and parts[2].isdigit():
                pid = int(parts[2])
            if len(parts) > 3:
                chat = int(parts[3])
    except ValueError:
        await safe_answer(c)
        return
    sfx = f":{chat}" if chat is not None else ""
    p = await get_post(pid) if pid else None
    note = None
    if action in ("list", "glist"):
        pass
    elif action == "guide":
        await safe_edit(c, OWNER_PAGES["ap"], kb([[btn("⬅️ Back", f"ap:glist:{chat}" if chat is not None else "ap:list", B)]]))
        await safe_answer(c)
        return
    elif action == "startall":
        await db.exec("UPDATE autoposts SET enabled=1, next_run=? + delay_sec", (now_ts(),))
        note = "▶️ Saare autoposts start."
    elif action == "stopall":
        await db.exec("UPDATE autoposts SET enabled=0")
        note = "⏸ Saare autoposts pause."
    elif pid and not p:
        note = "Ye post ab exist nahi karti."
    elif action == "toggle" and p:
        if p["enabled"]:
            await db.exec("UPDATE autoposts SET enabled=0 WHERE id=?", (pid,))
            note = f"#{pid} pause."
        else:
            await db.exec("UPDATE autoposts SET enabled=1, next_run=? WHERE id=?", (now_ts() + p["delay_sec"], pid))
            note = f"#{pid} start ({fmt_duration(p['delay_sec'])} baad)."
    elif action == "now" and p:
        spawn(send_post(pid))
        note = f"#{pid} bhej raha hoon…"
    elif action == "view" and p:
        with suppress(Exception):
            await send_content(c.from_user.id, p["kind"], p["file_id"], p["text"])
        await bot.send_message(c.from_user.id, describe_post(p, detailed=True))
    elif action == "del" and p:
        cancel = f"ap:glist:{chat}" if chat is not None else "ap:list"
        await safe_edit(c, f"⚠️ AutoPost <b>#{pid}</b> delete karna hai?",
                        kb([[btn("✅ Haan, delete", f"ap:delok:{pid}{sfx}", R), btn("❌ Cancel", cancel, B)]]))
        await safe_answer(c)
        return
    elif action == "delok" and p:
        await db.exec("DELETE FROM autoposts WHERE id=?", (pid,))
        note = f"#{pid} delete ho gaya."
    text, markup = await render_posts(chat)
    await safe_edit(c, text, markup)
    await safe_answer(c, note)


# ════════════════════════════════════════════════════════════════
# GROUP CONTROL PANEL (group admins)
# ════════════════════════════════════════════════════════════════

async def settings_text(chat_id: int) -> str:
    s = await get_settings(chat_id)
    on = lambda v: "ON 🟢" if v else "OFF 🔴"
    wd = fmt_duration(cleanup_seconds(s)) if cleanup_seconds(s) else "kabhi nahi"
    return (
        f"Welcome: {on(s['welcome_enabled'])}"
        f"{' (custom text)' if s['welcome_text'] else ''}{' + media' if s['welcome_file_id'] else ''}\n"
        f"Goodbye: {on(s['goodbye_enabled'])}{' (custom)' if s['goodbye_text'] else ''}\n"
        f"Welcome auto-delete: {wd}\n"
        f"Service cleanup: {on(s['clean_service'])}\n"
        f"Bot replies delete: {fmt_duration(AUTO_DELETE) if AUTO_DELETE else 'off'}\n"
        f"Warn limit: {WARN_LIMIT} → {WARN_ACTION}")


async def panel_text(chat_id: int, title: Optional[str]) -> str:
    return f"<b>🛡 GROUP CONTROL PANEL</b>\n{esc(title or 'Group')}\n{SEP}\n" + await settings_text(chat_id)


@dp.message(Command("panel"))
async def cmd_panel(m: Message):
    if not await need_admin(m):
        return
    await say(m, await panel_text(m.chat.id, m.chat.title), reply_markup=group_panel_menu())


async def cb_is_staff(c: CallbackQuery) -> bool:
    if not c.from_user or not c.message:
        return False
    uid, cid = c.from_user.id, c.message.chat.id
    if is_owner(uid) or await is_chat_admin(cid, uid):
        return True
    return bool(await db.one("SELECT 1 FROM custom_mods WHERE chat_id=? AND user_id=?", (cid, uid)))


@dp.callback_query(F.data.startswith("gp:"))
async def cb_group_panel(c: CallbackQuery):
    if not c.message or c.message.chat.type not in GROUPS:
        await safe_answer(c)
        return
    if not await cb_is_staff(c):
        await safe_answer(c, "🚫 Ye buttons sirf group admins ke liye hain.", True)
        return
    cid = c.message.chat.id
    act = c.data.split(":")[1]
    note = None
    if act == "close":
        with suppress(Exception):
            await c.message.delete()
        await safe_answer(c)
        return
    if act == "welon":
        await set_setting(cid, welcome_enabled=1); note = "Welcome ON"
    elif act == "weloff":
        await set_setting(cid, welcome_enabled=0); note = "Welcome OFF"
    elif act == "byeon":
        await set_setting(cid, goodbye_enabled=1); note = "Goodbye ON"
    elif act == "byeoff":
        await set_setting(cid, goodbye_enabled=0); note = "Goodbye OFF"
    elif act == "clnon":
        await set_setting(cid, clean_service=1); note = "Service cleanup ON"
    elif act == "clnoff":
        await set_setting(cid, clean_service=0); note = "Service cleanup OFF"
    elif act in ("lock", "unlock"):
        try:
            await bot.set_chat_permissions(cid, make_perms(act == "unlock"))
            note = "🔒 Group locked" if act == "lock" else "🔓 Group unlocked"
        except Exception:
            await safe_answer(c, "❌ Failed. Mujhe admin banao (Change group info right).", True)
            return
    elif act == "rules":
        s = await get_settings(cid)
        await safe_edit(c, f"📜 <b>Group Rules</b>\n{SEP}\n{s['rules'] or 'Rules abhi set nahi hain.'}",
                        kb([[btn("⬅️ Panel", "gp:refresh", B)]]))
        await safe_answer(c)
        return
    await safe_edit(c, await panel_text(cid, c.message.chat.title), group_panel_menu())
    await safe_answer(c, note)


# ════════════════════════════════════════════════════════════════
# ERRORS + STARTUP
# ════════════════════════════════════════════════════════════════

@dp.errors()
async def on_error(event):
    log.error("Unhandled error: %s", event.exception, exc_info=event.exception)
    return True


async def setup_commands():
    user_cmds = [
        BotCommand(command="start", description="Bot start karo"),
        BotCommand(command="help", description="Saare commands"),
        BotCommand(command="rules", description="Group rules"),
        BotCommand(command="id", description="ID dekho"),
        BotCommand(command="info", description="User info"),
        BotCommand(command="staff", description="Group admins"),
        BotCommand(command="report", description="Message report karo"),
        BotCommand(command="link", description="Group link"),
    ]
    admin_cmds = user_cmds + [
        BotCommand(command="panel", description="Group control panel"),
        BotCommand(command="ban", description="Ban member"),
        BotCommand(command="unban", description="Unban member"),
        BotCommand(command="kick", description="Kick member"),
        BotCommand(command="mute", description="Mute (30m / 2h)"),
        BotCommand(command="unmute", description="Unmute"),
        BotCommand(command="warn", description="Warn member"),
        BotCommand(command="warnings", description="Warning count"),
        BotCommand(command="promote", description="Admin banao"),
        BotCommand(command="demote", description="Admin hatao"),
        BotCommand(command="pin", description="Message pin"),
        BotCommand(command="unpin", description="Message unpin"),
        BotCommand(command="del", description="Message delete"),
        BotCommand(command="purge", description="Bulk delete"),
        BotCommand(command="lock", description="Group lock"),
        BotCommand(command="unlock", description="Group unlock"),
        BotCommand(command="settings", description="Group settings"),
        BotCommand(command="setrules", description="Rules set karo"),
        BotCommand(command="welcomehelp", description="Welcome variables"),
        BotCommand(command="setwelcometext", description="Welcome text set"),
        BotCommand(command="setgoodbye", description="Goodbye text set"),
    ]
    owner_cmds = [
        BotCommand(command="admin", description="Owner panel"),
        BotCommand(command="groups", description="Connected groups"),
        BotCommand(command="broadcast", description="Groups me broadcast"),
        BotCommand(command="07auto", description="Sab groups me autopost"),
        BotCommand(command="gcpost", description="Chune group me autopost"),
        BotCommand(command="posts", description="AutoPost list"),
        BotCommand(command="postshelp", description="AutoPost guide"),
        BotCommand(command="startpost", description="AutoPost start"),
        BotCommand(command="stoppost", description="AutoPost stop"),
        BotCommand(command="help", description="Commands"),
    ]
    with suppress(Exception):
        await bot.set_my_commands(user_cmds, scope=BotCommandScopeDefault())
        await bot.set_my_commands(user_cmds[:2], scope=BotCommandScopeAllPrivateChats())
        await bot.set_my_commands(user_cmds, scope=BotCommandScopeAllGroupChats())
        await bot.set_my_commands(admin_cmds, scope=BotCommandScopeAllChatAdministrators())
    for oid in OWNER_IDS:  # owner commands are visible ONLY in the owner's own DM
        with suppress(Exception):
            await bot.set_my_commands(owner_cmds, scope=BotCommandScopeChat(chat_id=oid))


async def main():
    global ME
    await db.open()
    for attempt in range(1, 6):
        try:
            ME = await bot.get_me()
            break
        except Exception as e:
            log.warning("get_me failed (%s/5): %s", attempt, e)
            if attempt == 5:
                sys.exit("❌ Telegram se connect nahi ho paya. BOT_TOKEN check karo.")
            await asyncio.sleep(3 * attempt)
    with suppress(Exception):
        await bot.delete_webhook(drop_pending_updates=False)
    await setup_commands()
    log.info("Started as @%s | owners=%s | db=%s", ME.username, sorted(OWNER_IDS), DB_PATH)
    sched = asyncio.create_task(scheduler())
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        sched.cancel()
        with suppress(Exception):
            await sched
        await db.close()
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
