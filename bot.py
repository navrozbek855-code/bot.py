import asyncio
import csv
import io
import logging
import os
import re
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ChatType, ContentType, MessageEntityType, ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    ChatPermissions,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

# ==============================================================================
# 1. KONFIGURATSIYA VA SOZLAMALAR
# ==============================================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "9190670265:AAHn-ly6piBpSm79FK8oC5BkKumtEtVl_fA")
OWNER_ID = int(os.getenv("OWNER_ID", "7693012837"))  # Asosiy admin (egasi) Telegram ID raqami
DB_PATH = os.getenv("DB_PATH", "antireklama_pro.db")

# Kesh muddati (soniyalarda) - Telegram API limitiga tushmaslik uchun
ADMIN_CACHE_TTL = 300

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("AntiReklamaBot")


# ==============================================================================
# 2. FSM HOLATLARI (STATES)
# ==============================================================================

class AdminStates(StatesGroup):
    # Reklama tarqatish (Broadcast)
    broadcast_target = State()
    broadcast_content = State()
    broadcast_button = State()
    broadcast_confirm = State()

    # Global taqiqlangan so'zlar
    add_global_word = State()
    del_global_word = State()

    # Majburiy obuna kanallari
    add_channel_id = State()
    add_channel_link = State()

    # Bot adminlari
    add_bot_admin = State()
    del_bot_admin = State()


class GroupSettingsStates(StatesGroup):
    add_group_word = State()
    del_group_word = State()
    add_whitelist = State()
    del_whitelist = State()
    set_welcome_text = State()
    set_warn_limit = State()
    set_mute_duration = State()


# ==============================================================================
# 3. MA'LUMOTLAR BAZASI QATLAMI (AIOSQLITE)
# ==============================================================================

class Database:
    def __init__(self, path: str):
        self.path = path
        self.conn: Optional[aiosqlite.Connection] = None

    async def connect(self):
        self.conn = await aiosqlite.connect(self.path)
        self.conn.row_factory = aiosqlite.Row
        await self.init_tables()
        logger.info("Ma'lumotlar bazasi muvaffaqiyatli ulandi: %s", self.path)

    async def close(self):
        if self.conn:
            await self.conn.close()

    async def init_tables(self):
        assert self.conn is not None
        await self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                full_name TEXT,
                joined_at TEXT DEFAULT CURRENT_TIMESTAMP,
                is_active INTEGER DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS groups (
                chat_id INTEGER PRIMARY KEY,
                title TEXT,
                username TEXT,
                added_at TEXT DEFAULT CURRENT_TIMESTAMP,
                is_active INTEGER DEFAULT 1,
                anti_link INTEGER DEFAULT 1,
                anti_forward INTEGER DEFAULT 1,
                anti_mention INTEGER DEFAULT 1,
                anti_bot INTEGER DEFAULT 1,
                anti_phone INTEGER DEFAULT 0,
                anti_sticker INTEGER DEFAULT 0,
                anti_voice INTEGER DEFAULT 0,
                anti_media INTEGER DEFAULT 0,
                delete_service INTEGER DEFAULT 1,
                warn_limit INTEGER DEFAULT 3,
                mute_minutes INTEGER DEFAULT 60,
                auto_delete_sec INTEGER DEFAULT 15,
                punishment TEXT DEFAULT 'mute',
                welcome_enabled INTEGER DEFAULT 0,
                welcome_text TEXT DEFAULT 'Xush kelibsiz, {name}! Guruhda reklama tarqatish taqiqlangan.'
            );

            CREATE TABLE IF NOT EXISTS warnings (
                chat_id INTEGER,
                user_id INTEGER,
                count INTEGER DEFAULT 0,
                last_warn_at TEXT,
                PRIMARY KEY (chat_id, user_id)
            );

            CREATE TABLE IF NOT EXISTS blacklist_words (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER DEFAULT 0,
                word TEXT NOT NULL,
                UNIQUE(chat_id, word)
            );

            CREATE TABLE IF NOT EXISTS whitelist (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                item TEXT NOT NULL,
                UNIQUE(chat_id, item)
            );

            CREATE TABLE IF NOT EXISTS bot_admins (
                user_id INTEGER PRIMARY KEY,
                added_by INTEGER,
                added_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS mandatory_channels (
                channel_id INTEGER PRIMARY KEY,
                title TEXT,
                invite_link TEXT
            );

            CREATE TABLE IF NOT EXISTS ad_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER,
                user_id INTEGER,
                reason TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS broadcast_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                admin_id INTEGER,
                target TEXT,
                sent_count INTEGER,
                failed_count INTEGER,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        await self.conn.commit()

    # --- FOYDALANUVCHILAR ---
    async def upsert_user(self, user_id: int, username: Optional[str], full_name: str):
        assert self.conn is not None
        await self.conn.execute(
            """
            INSERT INTO users (user_id, username, full_name, is_active)
            VALUES (?, ?, ?, 1)
            ON CONFLICT(user_id) DO UPDATE SET
                username = excluded.username,
                full_name = excluded.full_name,
                is_active = 1
            """,
            (user_id, username, full_name),
        )
        await self.conn.commit()

    async def set_user_inactive(self, user_id: int):
        assert self.conn is not None
        await self.conn.execute("UPDATE users SET is_active = 0 WHERE user_id = ?", (user_id,))
        await self.conn.commit()

    async def get_all_active_users(self) -> List[int]:
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT user_id FROM users WHERE is_active = 1")
        rows = await cursor.fetchall()
        return [r["user_id"] for r in rows]

    # --- GURUHLAR ---
    async def upsert_group(self, chat_id: int, title: str, username: Optional[str]):
        assert self.conn is not None
        await self.conn.execute(
            """
            INSERT INTO groups (chat_id, title, username, is_active)
            VALUES (?, ?, ?, 1)
            ON CONFLICT(chat_id) DO UPDATE SET
                title = excluded.title,
                username = excluded.username,
                is_active = 1
            """,
            (chat_id, title, username),
        )
        await self.conn.commit()

    async def set_group_inactive(self, chat_id: int):
        assert self.conn is not None
        await self.conn.execute("UPDATE groups SET is_active = 0 WHERE chat_id = ?", (chat_id,))
        await self.conn.commit()

    async def get_group(self, chat_id: int) -> Optional[Dict[str, Any]]:
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT * FROM groups WHERE chat_id = ?", (chat_id,))
        row = await cursor.fetchone()
        return dict(row) if row else None

    async def get_all_active_groups(self) -> List[Dict[str, Any]]:
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT * FROM groups WHERE is_active = 1 ORDER BY added_at DESC")
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def toggle_group_setting(self, chat_id: int, column: str) -> int:
        allowed = {
            "anti_link", "anti_forward", "anti_mention", "anti_bot",
            "anti_phone", "anti_sticker", "anti_voice", "anti_media",
            "delete_service", "welcome_enabled",
        }
        if column not in allowed:
            raise ValueError(f"Ruxsat etilmagan ustun: {column}")
        assert self.conn is not None
        group = await self.get_group(chat_id)
        if not group:
            return 0
        new_val = 0 if group[column] else 1
        await self.conn.execute(f"UPDATE groups SET {column} = ? WHERE chat_id = ?", (new_val, chat_id))
        await self.conn.commit()
        return new_val

    async def update_group_field(self, chat_id: int, column: str, value: Any):
        allowed = {"warn_limit", "mute_minutes", "auto_delete_sec", "punishment", "welcome_text"}
        if column not in allowed:
            raise ValueError(f"Ruxsat etilmagan ustun: {column}")
        assert self.conn is not None
        await self.conn.execute(f"UPDATE groups SET {column} = ? WHERE chat_id = ?", (value, chat_id))
        await self.conn.commit()

    # --- OGOHLANTIRISHLAR (WARNINGS) ---
    async def add_warning(self, chat_id: int, user_id: int) -> int:
        assert self.conn is not None
        now = datetime.now().isoformat()
        await self.conn.execute(
            """
            INSERT INTO warnings (chat_id, user_id, count, last_warn_at)
            VALUES (?, ?, 1, ?)
            ON CONFLICT(chat_id, user_id) DO UPDATE SET
                count = count + 1,
                last_warn_at = excluded.last_warn_at
            """,
            (chat_id, user_id, now),
        )
        await self.conn.commit()
        cursor = await self.conn.execute(
            "SELECT count FROM warnings WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        )
        row = await cursor.fetchone()
        return row["count"] if row else 1

    async def reset_warnings(self, chat_id: int, user_id: int):
        assert self.conn is not None
        await self.conn.execute(
            "DELETE FROM warnings WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        )
        await self.conn.commit()

    async def get_warnings(self, chat_id: int, user_id: int) -> int:
        assert self.conn is not None
        cursor = await self.conn.execute(
            "SELECT count FROM warnings WHERE chat_id = ? AND user_id = ?",
            (chat_id, user_id),
        )
        row = await cursor.fetchone()
        return row["count"] if row else 0

    # --- TAQIQLANGAN SO'ZLAR (BLACKLIST) ---
    async def add_blacklist_word(self, chat_id: int, word: str) -> bool:
        assert self.conn is not None
        try:
            await self.conn.execute(
                "INSERT INTO blacklist_words (chat_id, word) VALUES (?, ?)",
                (chat_id, word.lower().strip()),
            )
            await self.conn.commit()
            return True
        except aiosqlite.IntegrityError:
            return False

    async def del_blacklist_word(self, chat_id: int, word: str) -> bool:
        assert self.conn is not None
        cursor = await self.conn.execute(
            "DELETE FROM blacklist_words WHERE chat_id = ? AND word = ?",
            (chat_id, word.lower().strip()),
        )
        await self.conn.commit()
        return cursor.rowcount > 0

    async def get_blacklist_words(self, chat_id: int) -> List[str]:
        assert self.conn is not None
        cursor = await self.conn.execute(
            "SELECT word FROM blacklist_words WHERE chat_id = 0 OR chat_id = ?",
            (chat_id,),
        )
        rows = await cursor.fetchall()
        return [r["word"] for r in rows]

    async def get_exact_blacklist_words(self, chat_id: int) -> List[str]:
        assert self.conn is not None
        cursor = await self.conn.execute(
            "SELECT word FROM blacklist_words WHERE chat_id = ?",
            (chat_id,),
        )
        rows = await cursor.fetchall()
        return [r["word"] for r in rows]

    # --- OQ RO'YXAT (WHITELIST) ---
    async def add_whitelist(self, chat_id: int, item: str) -> bool:
        assert self.conn is not None
        try:
            await self.conn.execute(
                "INSERT INTO whitelist (chat_id, item) VALUES (?, ?)",
                (chat_id, item.lower().strip()),
            )
            await self.conn.commit()
            return True
        except aiosqlite.IntegrityError:
            return False

    async def del_whitelist(self, chat_id: int, item: str) -> bool:
        assert self.conn is not None
        cursor = await self.conn.execute(
            "DELETE FROM whitelist WHERE chat_id = ? AND item = ?",
            (chat_id, item.lower().strip()),
        )
        await self.conn.commit()
        return cursor.rowcount > 0

    async def get_whitelist(self, chat_id: int) -> List[str]:
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT item FROM whitelist WHERE chat_id = ?", (chat_id,))
        rows = await cursor.fetchall()
        return [r["item"] for r in rows]

    # --- BOT ADMINLARI ---
    async def is_bot_admin(self, user_id: int) -> bool:
        if user_id == OWNER_ID:
            return True
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT 1 FROM bot_admins WHERE user_id = ?", (user_id,))
        return (await cursor.fetchone()) is not None

    async def add_bot_admin(self, user_id: int, added_by: int) -> bool:
        assert self.conn is not None
        try:
            await self.conn.execute(
                "INSERT INTO bot_admins (user_id, added_by) VALUES (?, ?)",
                (user_id, added_by),
            )
            await self.conn.commit()
            return True
        except aiosqlite.IntegrityError:
            return False

    async def del_bot_admin(self, user_id: int) -> bool:
        assert self.conn is not None
        cursor = await self.conn.execute("DELETE FROM bot_admins WHERE user_id = ?", (user_id,))
        await self.conn.commit()
        return cursor.rowcount > 0

    async def get_bot_admins(self) -> List[int]:
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT user_id FROM bot_admins")
        rows = await cursor.fetchall()
        return [r["user_id"] for r in rows]

    # --- MAJBURIY OBUNA KANALLARI ---
    async def add_mandatory_channel(self, channel_id: int, title: str, invite_link: str):
        assert self.conn is not None
        await self.conn.execute(
            """
            INSERT OR REPLACE INTO mandatory_channels (channel_id, title, invite_link)
            VALUES (?, ?, ?)
            """,
            (channel_id, title, invite_link),
        )
        await self.conn.commit()

    async def del_mandatory_channel(self, channel_id: int) -> bool:
        assert self.conn is not None
        cursor = await self.conn.execute(
            "DELETE FROM mandatory_channels WHERE channel_id = ?",
            (channel_id,),
        )
        await self.conn.commit()
        return cursor.rowcount > 0

    async def get_mandatory_channels(self) -> List[Dict[str, Any]]:
        assert self.conn is not None
        cursor = await self.conn.execute("SELECT * FROM mandatory_channels")
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    # --- LOGLAR VA STATISTIKA ---
    async def log_deleted_ad(self, chat_id: int, user_id: int, reason: str):
        assert self.conn is not None
        await self.conn.execute(
            "INSERT INTO ad_logs (chat_id, user_id, reason) VALUES (?, ?, ?)",
            (chat_id, user_id, reason),
        )
        await self.conn.commit()

    async def log_broadcast(self, admin_id: int, target: str, sent: int, failed: int):
        assert self.conn is not None
        await self.conn.execute(
            "INSERT INTO broadcast_logs (admin_id, target, sent_count, failed_count) VALUES (?, ?, ?, ?)",
            (admin_id, target, sent, failed),
        )
        await self.conn.commit()

    async def get_stats(self) -> Dict[str, int]:
        assert self.conn is not None
        stats = {}
        queries = {
            "total_users": "SELECT COUNT(*) FROM users",
            "active_users": "SELECT COUNT(*) FROM users WHERE is_active = 1",
            "total_groups": "SELECT COUNT(*) FROM groups",
            "active_groups": "SELECT COUNT(*) FROM groups WHERE is_active = 1",
            "total_ads": "SELECT COUNT(*) FROM ad_logs",
            "today_ads": "SELECT COUNT(*) FROM ad_logs WHERE date(created_at) = date('now')",
            "total_broadcasts": "SELECT COUNT(*) FROM broadcast_logs",
        }
        for key, q in queries.items():
            cur = await self.conn.execute(q)
            row = await cur.fetchone()
            stats[key] = row[0] if row else 0
        return stats

    async def get_group_stats(self, chat_id: int) -> Dict[str, int]:
        assert self.conn is not None
        cur1 = await self.conn.execute("SELECT COUNT(*) FROM ad_logs WHERE chat_id = ?", (chat_id,))
        cur2 = await self.conn.execute(
            "SELECT COUNT(*) FROM ad_logs WHERE chat_id = ? AND date(created_at) = date('now')",
            (chat_id,),
        )
        return {
            "total": (await cur1.fetchone())[0],
            "today": (await cur2.fetchone())[0],
        }


# ==============================================================================
# 4. REKLAMA VA SPAM ANIQLASH DVIGATELI (AD DETECTOR)
# ==============================================================================

URL_REGEX = re.compile(
    r"(https?://[^\s]+|www\.[^\s]+|t\.me/[^\s]+|telegram\.me/[^\s]+|bit\.ly/[^\s]+|youtu\.be/[^\s]+|"
    r"[a-zA-Z0-9-]+\.(uz|ru|com|net|org|me|io|xyz|info|biz|tv|site|online|shop)(/[^\s]*)?)",
    re.IGNORECASE,
)
MENTION_REGEX = re.compile(r"@[a-zA-Z0-9_]{4,32}")
PHONE_REGEX = re.compile(r"(\+998[\s\-]?\d{2}[\s\-]?\d{3}[\s\-]?\d{2}[\s\-]?\d{2}|\b9\d[\s\-]?\d{3}[\s\-]?\d{2}[\s\-]?\d{2}\b)")

# Admin kesh: {chat_id: (timestamp, set_of_admin_ids)}
ADMIN_CACHE: Dict[int, Tuple[float, set]] = {}


async def is_group_admin(bot: Bot, chat_id: int, user_id: int) -> bool:
    if user_id == OWNER_ID:
        return True
    now = time.time()
    cached = ADMIN_CACHE.get(chat_id)
    if cached and (now - cached[0]) < ADMIN_CACHE_TTL:
        return user_id in cached[1]
    try:
        admins = await bot.get_chat_administrators(chat_id)
        admin_ids = {m.user.id for m in admins}
        ADMIN_CACHE[chat_id] = (now, admin_ids)
        return user_id in admin_ids
    except Exception:
        return False


def clear_admin_cache(chat_id: int):
    ADMIN_CACHE.pop(chat_id, None)


async def detect_advertisement(
    message: Message,
    group_cfg: Dict[str, Any],
    blacklist: List[str],
    whitelist: List[str],
) -> Optional[str]:
    """
    Xabarda reklama yoki taqiqlangan kontent borligini tekshiradi.
    Agar topilsa — sababini (str) qaytaradi, aks holda None.
    """
    text = (message.text or message.caption or "").strip()
    lower_text = text.lower()
    entities = message.entities or message.caption_entities or []

    # Oq ro'yxat tekshiruvi: agar matnda ruxsat etilgan domen/username bo'lsa
    def is_whitelisted(found: str) -> bool:
        f_low = found.lower()
        return any(w in f_low for w in whitelist)

    # 1. Forward (uzatilgan) xabarlar
    if group_cfg["anti_forward"] and (
        message.forward_origin is not None
        or message.forward_from is not None
        or message.forward_from_chat is not None
    ):
        return "Uzatilgan (Forward) reklama xabari"

    # 2. Inline bot orqali yuborilgan reklama
    if group_cfg["anti_bot"] and message.via_bot is not None:
        return f"Inline bot (@{message.via_bot.username}) orqali reklama"

    # 3. Stiker / Ovozli xabar / Media cheklovlari
    if group_cfg["anti_sticker"] and message.sticker is not None:
        return "Stiker yuborish taqiqlangan"
    if group_cfg["anti_voice"] and (message.voice is not None or message.video_note is not None):
        return "Ovozli/video xabar yuborish taqiqlangan"
    if group_cfg["anti_media"] and (
        message.photo or message.video or message.animation or message.document
    ):
        return "Media fayl yuborish taqiqlangan"

    # 4. Yashirin havolalar (MessageEntity)
    if group_cfg["anti_link"]:
        for ent in entities:
            if ent.type == MessageEntityType.TEXT_LINK and ent.url:
                if not is_whitelisted(ent.url):
                    return "Yashirin havola (Text Link)"
            elif ent.type == MessageEntityType.URL:
                url_str = text[ent.offset : ent.offset + ent.length]
                if not is_whitelisted(url_str):
                    return "Havola (URL)"

        # Regex orqali havola tekshirish
        for match in URL_REGEX.finditer(text):
            if not is_whitelisted(match.group(0)):
                return "Reklama havolasi (Link)"

    # 5. @username (Mention) tekshiruvi
    if group_cfg["anti_mention"]:
        for match in MENTION_REGEX.finditer(text):
            if not is_whitelisted(match.group(0)):
                return f"Username reklama ({match.group(0)})"

    # 6. Telefon raqam tekshiruvi
    if group_cfg["anti_phone"] and PHONE_REGEX.search(text):
        return "Telefon raqam qoldirish taqiqlangan"

    # 7. Taqiqlangan so'zlar (Global + Guruh)
    for bad_word in blacklist:
        if bad_word and bad_word in lower_text:
            return f"Taqiqlangan so'z ishlatildi"

    return None


async def auto_delete_message(msg: Message, delay: int):
    if delay <= 0:
        return
    await asyncio.sleep(delay)
    try:
        await msg.delete()
    except Exception:
        pass


# ==============================================================================
# 5. KLAVIATURALAR (INLINE KEYBOARDS)
# ==============================================================================

def main_start_kb(bot_username: str, is_admin: bool) -> InlineKeyboardMarkup:
    buttons = [
        [
            InlineKeyboardButton(
                text="➕ Guruhga qo'shish",
                url=f"https://t.me/{bot_username}?startgroup=true&admin=delete_messages+restrict_members+invite_users+pin_messages",
            )
        ],
        [
            InlineKeyboardButton(text="📖 Qo'llanma", callback_data="user_help"),
            InlineKeyboardButton(text="📊 Bot statistikasi", callback_data="user_stats"),
        ],
    ]
    if is_admin:
        buttons.append([InlineKeyboardButton(text="👑 Admin Panel", callback_data="adm_main")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def admin_main_kb(is_owner: bool) -> InlineKeyboardMarkup:
    buttons = [
        [
            InlineKeyboardButton(text="📊 Statistika", callback_data="adm_stats"),
            InlineKeyboardButton(text="📢 Reklama berish", callback_data="adm_broadcast"),
        ],
        [
            InlineKeyboardButton(text="🚫 Global so'zlar", callback_data="adm_words"),
            InlineKeyboardButton(text="🔒 Majburiy obuna", callback_data="adm_channels"),
        ],
        [
            InlineKeyboardButton(text="👥 Guruhlar ro'yxati", callback_data="adm_groups:0"),
            InlineKeyboardButton(text="📥 Bazani eksport", callback_data="adm_export"),
        ],
    ]
    if is_owner:
        buttons.append([InlineKeyboardButton(text="👮‍♂️ Bot adminlari", callback_data="adm_admins")])
    buttons.append([InlineKeyboardButton(text="🔙 Bosh menyu", callback_data="back_start")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def broadcast_target_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="👤 Faqat foydalanuvchilarga", callback_data="bc_target:users")],
            [InlineKeyboardButton(text="👥 Faqat guruhlarga", callback_data="bc_target:groups")],
            [InlineKeyboardButton(text="🌐 Hammasiga (User + Guruh)", callback_data="bc_target:all")],
            [InlineKeyboardButton(text="❌ Bekor qilish", callback_data="adm_main")],
        ]
    )


def broadcast_confirm_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="✅ Yuborishni boshlash", callback_data="bc_confirm:yes"),
                InlineKeyboardButton(text="❌ Bekor qilish", callback_data="bc_confirm:no"),
            ]
        ]
    )


def group_settings_kb(chat_id: int, cfg: Dict[str, Any]) -> InlineKeyboardMarkup:
    def icon(val: int) -> str:
        return "✅" if val else "❌"

    punish_label = "🔇 Mute" if cfg["punishment"] == "mute" else "🚫 Ban"

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text=f"{icon(cfg['anti_link'])} Havola (Link)", callback_data=f"gset:{chat_id}:anti_link"),
                InlineKeyboardButton(text=f"{icon(cfg['anti_forward'])} Forward", callback_data=f"gset:{chat_id}:anti_forward"),
            ],
            [
                InlineKeyboardButton(text=f"{icon(cfg['anti_mention'])} @Username", callback_data=f"gset:{chat_id}:anti_mention"),
                InlineKeyboardButton(text=f"{icon(cfg['anti_bot'])} Inline bot", callback_data=f"gset:{chat_id}:anti_bot"),
            ],
            [
                InlineKeyboardButton(text=f"{icon(cfg['anti_phone'])} Telefon raqam", callback_data=f"gset:{chat_id}:anti_phone"),
                InlineKeyboardButton(text=f"{icon(cfg['anti_sticker'])} Stikerlar", callback_data=f"gset:{chat_id}:anti_sticker"),
            ],
            [
                InlineKeyboardButton(text=f"{icon(cfg['anti_voice'])} Ovozli xabar", callback_data=f"gset:{chat_id}:anti_voice"),
                InlineKeyboardButton(text=f"{icon(cfg['anti_media'])} Media fayllar", callback_data=f"gset:{chat_id}:anti_media"),
            ],
            [
                InlineKeyboardButton(text=f"{icon(cfg['delete_service'])} Kirdi-chiqdi tozalash", callback_data=f"gset:{chat_id}:delete_service"),
                InlineKeyboardButton(text=f"{icon(cfg['welcome_enabled'])} Salomlashish", callback_data=f"gset:{chat_id}:welcome_enabled"),
            ],
            [
                InlineKeyboardButton(text=f"⚖️ Jazo: {punish_label}", callback_data=f"gpunish:{chat_id}"),
                InlineKeyboardButton(text=f"⚠️ Limit: {cfg['warn_limit']} ta", callback_data=f"gwarnlim:{chat_id}"),
            ],
            [
                InlineKeyboardButton(text=f"⏱ Mute: {cfg['mute_minutes']} daq", callback_data=f"gmutetime:{chat_id}"),
                InlineKeyboardButton(text="📊 Guruh statistikasi", callback_data=f"gstat:{chat_id}"),
            ],
            [
                InlineKeyboardButton(text="❌ Yopish", callback_data="close_msg"),
            ],
        ]
    )


# ==============================================================================
# 6. ROUTERLAR VA ASOSIY OB'YEKTLAR
# ==============================================================================

db = Database(DB_PATH)
user_router = Router()
admin_router = Router()
group_router = Router()


# ==============================================================================
# 7. MAJBURIY OBUNA TEKSHIRUVI
# ==============================================================================

async def check_force_sub(bot: Bot, user_id: int) -> Tuple[bool, List[Dict[str, Any]]]:
    if await db.is_bot_admin(user_id):
        return True, []
    channels = await db.get_mandatory_channels()
    not_joined = []
    for ch in channels:
        try:
            member = await bot.get_chat_member(ch["channel_id"], user_id)
            if member.status in (ChatMemberStatus.LEFT, ChatMemberStatus.KICKED):
                not_joined.append(ch)
        except Exception:
            # Agar bot kanalda admin bo'lmasa, tekshiruvni o'tkazib yuboradi
            continue
    return len(not_joined) == 0, not_joined


def force_sub_kb(channels: List[Dict[str, Any]]) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text=f"📢 {ch['title']}", url=ch["invite_link"])]
        for ch in channels
    ]
    rows.append([InlineKeyboardButton(text="✅ Obunani tekshirish", callback_data="check_sub")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ==============================================================================
# 8. SHAXSIY CHAT (USER) HANDLERLARI
# ==============================================================================

@user_router.message(CommandStart(), F.chat.type == ChatType.PRIVATE)
async def cmd_start(message: Message, bot: Bot, state: FSMContext):
    await state.clear()
    user = message.from_user
    assert user is not None
    await db.upsert_user(user.id, user.username, user.full_name)

    ok, missing = await check_force_sub(bot, user.id)
    if not ok:
        await message.answer(
            "❗️ Botdan foydalanish uchun quyidagi kanallarga obuna bo'ling:",
            reply_markup=force_sub_kb(missing),
        )
        return

    me = await bot.get_me()
    is_adm = await db.is_bot_admin(user.id)
    text = (
        f"👋 <b>Assalomu alaykum, {user.full_name}!</b>\n\n"
        "🛡 Men guruhlaringizni <b>reklama, havola, spam, forward va kirdi-chiqdi xabarlardan</b> "
        "24/7 avtomatik tozalovchi professional botman.\n\n"
        "📌 <b>Ishga tushirish uchun:</b>\n"
        "1. Pastdagi tugma orqali meni guruhingizga qo'shing.\n"
        "2. Menga <b>Admin</b> huquqini bering.\n"
        "3. Guruhda <code>/settings</code> buyrug'ini yozib, o'zingizga moslang!"
    )
    await message.answer(text, reply_markup=main_start_kb(me.username or "", is_adm))


@user_router.callback_query(F.data == "check_sub")
async def cb_check_sub(call: CallbackQuery, bot: Bot):
    ok, missing = await check_force_sub(bot, call.from_user.id)
    if not ok:
        await call.answer("❌ Hali barcha kanallarga obuna bo'lmadingiz!", show_alert=True)
        return
    await call.message.delete()
    me = await bot.get_me()
    is_adm = await db.is_bot_admin(call.from_user.id)
    await call.message.answer(
        "✅ Obuna tasdiqlandi! Botdan foydalanishingiz mumkin.",
        reply_markup=main_start_kb(me.username or "", is_adm),
    )


@user_router.callback_query(F.data == "back_start")
async def cb_back_start(call: CallbackQuery, bot: Bot, state: FSMContext):
    await state.clear()
    me = await bot.get_me()
    is_adm = await db.is_bot_admin(call.from_user.id)
    await call.message.edit_text(
        "🏠 <b>Bosh menyu</b>\n\nKerakli bo'limni tanlang:",
        reply_markup=main_start_kb(me.username or "", is_adm),
    )


@user_router.callback_query(F.data == "user_help")
async def cb_user_help(call: CallbackQuery):
    text = (
        "📖 <b>Guruh adminlari uchun buyruqlar:</b>\n\n"
        "• <code>/settings</code> — Guruh himoya sozlamalarini ochish\n"
        "• <code>/warn</code> (reply) — Foydalanuvchiga ogohlantirish berish\n"
        "• <code>/unwarn</code> (reply) — Ogohlantirishlarni tozalash\n"
        "• <code>/mute 30</code> (reply) — 30 daqiqaga yozishdan cheklash\n"
        "• <code>/unmute</code> (reply) — Cheklovni olib tashlash\n"
        "• <code>/ban</code> (reply) — Guruhdan chiqarib yuborish\n"
        "• <code>/addword so'z</code> — Guruh uchun taqiqlangan so'z qo'shish\n"
        "• <code>/delword so'z</code> — Taqiqlangan so'zni o'chirish\n"
        "• <code>/whitelist domen</code> — Ruxsat etilgan havola/username qo'shish\n"
        "• <code>/stats</code> — Guruhda o'chirilgan reklamalar statistikasi"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Orqaga", callback_data="back_start")]])
    await call.message.edit_text(text, reply_markup=kb)


@user_router.callback_query(F.data == "user_stats")
async def cb_user_stats(call: CallbackQuery):
    s = await db.get_stats()
    text = (
        "📊 <b>Botning umumiy statistikasi:</b>\n\n"
        f"👥 Faol guruhlar: <b>{s['active_groups']}</b>\n"
        f"👤 Foydalanuvchilar: <b>{s['active_users']}</b>\n"
        f"🗑 Bugun tozalangan reklamalar: <b>{s['today_ads']}</b>\n"
        f"🛡 Jami tozalangan reklamalar: <b>{s['total_ads']}</b>"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Orqaga", callback_data="back_start")]])
    await call.message.edit_text(text, reply_markup=kb)


@user_router.callback_query(F.data == "close_msg")
async def cb_close_msg(call: CallbackQuery):
    try:
        await call.message.delete()
    except Exception:
        await call.answer()


# ==============================================================================
# 9. ADMIN PANEL HANDLERLARI (STATISTIKA, REKLAMA, SO'ZLAR, KANALLAR, EKSPORT)
# ==============================================================================

@admin_router.message(Command("admin"), F.chat.type == ChatType.PRIVATE)
async def cmd_admin(message: Message, state: FSMContext):
    if not await db.is_bot_admin(message.from_user.id):
        return
    await state.clear()
    await message.answer(
        "👑 <b>Admin Panelga xush kelibsiz!</b>\n\nKerakli bo'limni tanlang:",
        reply_markup=admin_main_kb(message.from_user.id == OWNER_ID),
    )


@admin_router.callback_query(F.data == "adm_main")
async def cb_adm_main(call: CallbackQuery, state: FSMContext):
    if not await db.is_bot_admin(call.from_user.id):
        await call.answer("⛔️ Ruxsat yo'q!", show_alert=True)
        return
    await state.clear()
    await call.message.edit_text(
        "👑 <b>Admin Panel</b>\n\nKerakli bo'limni tanlang:",
        reply_markup=admin_main_kb(call.from_user.id == OWNER_ID),
    )


@admin_router.callback_query(F.data == "adm_stats")
async def cb_adm_stats(call: CallbackQuery):
    if not await db.is_bot_admin(call.from_user.id):
        return
    s = await db.get_stats()
    text = (
        "📊 <b>Batafsil Statistika</b>\n\n"
        f"👤 Jami foydalanuvchilar: <b>{s['total_users']}</b> (Faol: <b>{s['active_users']}</b>)\n"
        f"👥 Jami guruhlar: <b>{s['total_groups']}</b> (Faol: <b>{s['active_groups']}</b>)\n"
        f"🗑 Bugun o'chirilgan reklamalar: <b>{s['today_ads']}</b>\n"
        f"🛡 Jami o'chirilgan reklamalar: <b>{s['total_ads']}</b>\n"
        f"📢 Yuborilgan reklamalar (Broadcast): <b>{s['total_broadcasts']}</b>"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Admin Panel", callback_data="adm_main")]])
    await call.message.edit_text(text, reply_markup=kb)


# --- REKLAMA BERISH (BROADCAST) ---

@admin_router.callback_query(F.data == "adm_broadcast")
async def cb_adm_broadcast(call: CallbackQuery, state: FSMContext):
    if not await db.is_bot_admin(call.from_user.id):
        return
    await state.set_state(AdminStates.broadcast_target)
    await call.message.edit_text(
        "📢 <b>Reklama tarqatish (Broadcast)</b>\n\nReklama qayerga yuborilsin?",
        reply_markup=broadcast_target_kb(),
    )


@admin_router.callback_query(F.data.startswith("bc_target:"), AdminStates.broadcast_target)
async def cb_bc_target(call: CallbackQuery, state: FSMContext):
    target = call.data.split(":")[1]
    await state.update_data(target=target)
    await state.set_state(AdminStates.broadcast_content)
    await call.message.edit_text(
        "✍️ <b>Reklama postini yuboring:</b>\n\n"
        "Matn, rasm, video, hujjat yoki istalgan tayyor postni yuborishingiz mumkin.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text="❌ Bekor qilish", callback_data="adm_main")]]
        ),
    )


@admin_router.message(AdminStates.broadcast_content, F.chat.type == ChatType.PRIVATE)
async def msg_bc_content(message: Message, state: FSMContext):
    await state.update_data(
        from_chat_id=message.chat.id,
        message_id=message.message_id,
    )
    await state.set_state(AdminStates.broadcast_button)
    await message.answer(
        "🔗 <b>Reklama ostiga tugma (URL) qo'shasizmi?</b>\n\n"
        "Qo'shish uchun quyidagi formatda yuboring:\n"
        "<code>Kanalga o'tish | https://t.me/kanalingiz</code>\n\n"
        "Agar tugma kerak bo'lmasa, <b>O'tkazib yuborish</b> tugmasini bosing.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="⏭ O'tkazib yuborish", callback_data="bc_skip_btn")],
                [InlineKeyboardButton(text="❌ Bekor qilish", callback_data="adm_main")],
            ]
        ),
    )


@admin_router.callback_query(F.data == "bc_skip_btn", AdminStates.broadcast_button)
async def cb_bc_skip_btn(call: CallbackQuery, state: FSMContext):
    await state.update_data(btn_text=None, btn_url=None)
    await state.set_state(AdminStates.broadcast_confirm)
    data = await state.get_data()
    await call.message.edit_text(
        f"✅ <b>Reklama tayyor!</b>\n\n"
        f"🎯 Manzil: <b>{data['target'].upper()}</b>\n"
        f"🔗 Tugma: <i>Yo'q</i>\n\n"
        "Yuborishni tasdiqlaysizmi?",
        reply_markup=broadcast_confirm_kb(),
    )


@admin_router.message(AdminStates.broadcast_button, F.chat.type == ChatType.PRIVATE)
async def msg_bc_button(message: Message, state: FSMContext):
    if not message.text or "|" not in message.text:
        await message.answer("❗️ Noto'g'ri format! Namuna:\n<code>Batafsil | https://t.me/kanal</code>")
        return
    parts = [p.strip() for p in message.text.split("|", 1)]
    if len(parts) != 2 or not parts[1].startswith(("http://", "https://", "tg://")):
        await message.answer("❗️ Havola <code>https://</code> bilan boshlanishi kerak!")
        return
    await state.update_data(btn_text=parts[0], btn_url=parts[1])
    await state.set_state(AdminStates.broadcast_confirm)
    data = await state.get_data()
    await message.answer(
        f"✅ <b>Reklama tayyor!</b>\n\n"
        f"🎯 Manzil: <b>{data['target'].upper()}</b>\n"
        f"🔗 Tugma: <b>{parts[0]}</b> ({parts[1]})\n\n"
        "Yuborishni tasdiqlaysizmi?",
        reply_markup=broadcast_confirm_kb(),
    )


@admin_router.callback_query(F.data.startswith("bc_confirm:"), AdminStates.broadcast_confirm)
async def cb_bc_confirm(call: CallbackQuery, bot: Bot, state: FSMContext):
    decision = call.data.split(":")[1]
    if decision == "no":
        await state.clear()
        await call.message.edit_text(
            "❌ Reklama tarqatish bekor qilindi.",
            reply_markup=admin_main_kb(call.from_user.id == OWNER_ID),
        )
        return

    data = await state.get_data()
    await state.clear()

    target = data["target"]
    from_chat_id = data["from_chat_id"]
    msg_id = data["message_id"]
    reply_markup = None
    if data.get("btn_text") and data.get("btn_url"):
        reply_markup = InlineKeyboardMarkup(
            inline_keyboard=[[InlineKeyboardButton(text=data["btn_text"], url=data["btn_url"])]]
        )

    recipients: List[Tuple[int, str]] = []
    if target in ("users", "all"):
        for uid in await db.get_all_active_users():
            recipients.append((uid, "user"))
    if target in ("groups", "all"):
        for g in await db.get_all_active_groups():
            recipients.append((g["chat_id"], "group"))

    total = len(recipients)
    status_msg = await call.message.edit_text(f"🚀 Reklama tarqatish boshlandi...\nJami qabul qiluvchilar: <b>{total}</b>")

    sent = 0
    failed = 0
    for idx, (chat_id, r_type) in enumerate(recipients, start=1):
        try:
            await bot.copy_message(
                chat_id=chat_id,
                from_chat_id=from_chat_id,
                message_id=msg_id,
                reply_markup=reply_markup,
            )
            sent += 1
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after)
            try:
                await bot.copy_message(
                    chat_id=chat_id,
                    from_chat_id=from_chat_id,
                    message_id=msg_id,
                    reply_markup=reply_markup,
                )
                sent += 1
            except Exception:
                failed += 1
        except TelegramForbiddenError:
            failed += 1
            if r_type == "user":
                await db.set_user_inactive(chat_id)
            else:
                await db.set_group_inactive(chat_id)
        except Exception:
            failed += 1

        if idx % 25 == 0 or idx == total:
            try:
                await status_msg.edit_text(
                    f"⏳ <b>Jarayon: {idx}/{total}</b>\n"
                    f"✅ Yuborildi: <b>{sent}</b>\n"
                    f"❌ Xatolik: <b>{failed}</b>"
                )
            except Exception:
                pass
        await asyncio.sleep(0.05)

    await db.log_broadcast(call.from_user.id, target, sent, failed)
    await status_msg.edit_text(
        f"🏁 <b>Reklama tarqatish yakunlandi!</b>\n\n"
        f"🎯 Manzil: <b>{target.upper()}</b>\n"
        f"✅ Muvaffaqiyatli: <b>{sent}</b>\n"
        f"❌ Yetib bormadi: <b>{failed}</b>",
        reply_markup=admin_main_kb(call.from_user.id == OWNER_ID),
    )


# --- GLOBAL TAQIQLANGAN SO'ZLAR ---

@admin_router.callback_query(F.data == "adm_words")
async def cb_adm_words(call: CallbackQuery):
    if not await db.is_bot_admin(call.from_user.id):
        return
    words = await db.get_exact_blacklist_words(0)
    words_str = ", ".join(f"<code>{w}</code>" for w in words) if words else "<i>Hozircha yo'q</i>"
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="➕ So'z qo'shish", callback_data="adm_add_word"),
                InlineKeyboardButton(text="➖ So'z o'chirish", callback_data="adm_del_word"),
            ],
            [InlineKeyboardButton(text="🔙 Admin Panel", callback_data="adm_main")],
        ]
    )
    await call.message.edit_text(
        f"🚫 <b>Global taqiqlangan so'zlar</b> (barcha guruhlarda ishlaydi):\n\n{words_str}",
        reply_markup=kb,
    )


@admin_router.callback_query(F.data == "adm_add_word")
async def cb_adm_add_word(call: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.add_global_word)
    await call.message.edit_text(
        "✍️ Taqiqlanadigan so'z(lar)ni yuboring (vergul bilan ajratish mumkin):\n"
        "Masalan: <code>kazino, 1xbet, kredit, pul ishlash</code>"
    )


@admin_router.message(AdminStates.add_global_word, F.chat.type == ChatType.PRIVATE)
async def msg_add_global_word(message: Message, state: FSMContext):
    if not message.text:
        return
    words = [w.strip() for w in message.text.split(",") if w.strip()]
    added = 0
    for w in words:
        if await db.add_blacklist_word(0, w):
            added += 1
    await state.clear()
    await message.answer(
        f"✅ <b>{added}</b> ta yangi global taqiqlangan so'z qo'shildi.",
        reply_markup=admin_main_kb(message.from_user.id == OWNER_ID),
    )


@admin_router.callback_query(F.data == "adm_del_word")
async def cb_adm_del_word(call: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.del_global_word)
    await call.message.edit_text("🗑 O'chiriladigan so'zni yozib yuboring:")


@admin_router.message(AdminStates.del_global_word, F.chat.type == ChatType.PRIVATE)
async def msg_del_global_word(message: Message, state: FSMContext):
    if not message.text:
        return
    ok = await db.del_blacklist_word(0, message.text.strip())
    await state.clear()
    res = "✅ So'z o'chirildi." if ok else "❌ Bunday so'z topilmadi."
    await message.answer(res, reply_markup=admin_main_kb(message.from_user.id == OWNER_ID))


# --- MAJBURIY OBUNA KANALLARI ---

@admin_router.callback_query(F.data == "adm_channels")
async def cb_adm_channels(call: CallbackQuery):
    if not await db.is_bot_admin(call.from_user.id):
        return
    channels = await db.get_mandatory_channels()
    lines = [f"• <b>{c['title']}</b> (<code>{c['channel_id']}</code>)" for c in channels]
    text = "🔒 <b>Majburiy obuna kanallari:</b>\n\n" + ("\n".join(lines) if lines else "<i>Kanallar ulanmagan</i>")
    rows = [[InlineKeyboardButton(text="➕ Kanal qo'shish", callback_data="adm_add_ch")]]
    for c in channels:
        rows.append([InlineKeyboardButton(text=f"🗑 O'chirish: {c['title']}", callback_data=f"adm_del_ch:{c['channel_id']}")])
    rows.append([InlineKeyboardButton(text="🔙 Admin Panel", callback_data="adm_main")])
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@admin_router.callback_query(F.data == "adm_add_ch")
async def cb_adm_add_ch(call: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.add_channel_id)
    await call.message.edit_text(
        "📢 Kanal ID raqamini yuboring (masalan: <code>-1001234567890</code>).\n"
        "⚠️ Bot ushbu kanalda <b>Admin</b> bo'lishi shart!"
    )


@admin_router.message(AdminStates.add_channel_id, F.chat.type == ChatType.PRIVATE)
async def msg_add_ch_id(message: Message, bot: Bot, state: FSMContext):
    try:
        ch_id = int(message.text.strip())
        chat = await bot.get_chat(ch_id)
    except Exception:
        await message.answer("❌ Kanal topilmadi yoki bot kanalda admin emas. Qayta urinib ko'ring:")
        return
    await state.update_data(channel_id=ch_id, title=chat.title or "Kanal")
    await state.set_state(AdminStates.add_channel_link)
    await message.answer("🔗 Kanalning taklif havolasini (invite link) yuboring:")


@admin_router.message(AdminStates.add_channel_link, F.chat.type == ChatType.PRIVATE)
async def msg_add_ch_link(message: Message, state: FSMContext):
    link = (message.text or "").strip()
    if not link.startswith("https://t.me/"):
        await message.answer("❗️ Havola <code>https://t.me/</code> bilan boshlanishi kerak!")
        return
    data = await state.get_data()
    await db.add_mandatory_channel(data["channel_id"], data["title"], link)
    await state.clear()
    await message.answer(
        f"✅ <b>{data['title']}</b> majburiy obuna ro'yxatiga qo'shildi!",
        reply_markup=admin_main_kb(message.from_user.id == OWNER_ID),
    )


@admin_router.callback_query(F.data.startswith("adm_del_ch:"))
async def cb_adm_del_ch(call: CallbackQuery):
    ch_id = int(call.data.split(":")[1])
    await db.del_mandatory_channel(ch_id)
    await call.answer("🗑 Kanal o'chirildi!", show_alert=True)
    await cb_adm_channels(call)


# --- GURUHLAR RO'YXATI (PAGINATION) ---

@admin_router.callback_query(F.data.startswith("adm_groups:"))
async def cb_adm_groups(call: CallbackQuery):
    if not await db.is_bot_admin(call.from_user.id):
        return
    page = int(call.data.split(":")[1])
    groups = await db.get_all_active_groups()
    per_page = 8
    start = page * per_page
    chunk = groups[start : start + per_page]

    if not chunk:
        text = "👥 <b>Faol guruhlar ro'yxati bo'sh.</b>"
    else:
        lines = []
        for i, g in enumerate(chunk, start=start + 1):
            uname = f" (@{g['username']})" if g["username"] else ""
            lines.append(f"{i}. <b>{g['title']}</b>{uname} — <code>{g['chat_id']}</code>")
        text = f"👥 <b>Faol guruhlar ({len(groups)} ta):</b>\n\n" + "\n".join(lines)

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️ Oldingi", callback_data=f"adm_groups:{page - 1}"))
    if start + per_page < len(groups):
        nav.append(InlineKeyboardButton(text="Keyingi ➡️", callback_data=f"adm_groups:{page + 1}"))

    rows = []
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton(text="🔙 Admin Panel", callback_data="adm_main")])
    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


# --- BOT ADMINLARI (FAQAT OWNER UCHUN) ---

@admin_router.callback_query(F.data == "adm_admins")
async def cb_adm_admins(call: CallbackQuery):
    if call.from_user.id != OWNER_ID:
        await call.answer("⛔️ Faqat bot egasi uchun!", show_alert=True)
        return
    admins = await db.get_bot_admins()
    adm_str = "\n".join(f"• <code>{a}</code>" for a in admins) if admins else "<i>Qo'shimcha adminlar yo'q</i>"
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="➕ Admin qo'shish", callback_data="adm_add_admin"),
                InlineKeyboardButton(text="➖ Admin o'chirish", callback_data="adm_del_admin"),
            ],
            [InlineKeyboardButton(text="🔙 Admin Panel", callback_data="adm_main")],
        ]
    )
    await call.message.edit_text(f"👮‍♂️ <b>Bot adminlari:</b>\n\n{adm_str}", reply_markup=kb)


@admin_router.callback_query(F.data == "adm_add_admin")
async def cb_adm_add_admin(call: CallbackQuery, state: FSMContext):
    if call.from_user.id != OWNER_ID:
        return
    await state.set_state(AdminStates.add_bot_admin)
    await call.message.edit_text("✍️ Yangi adminning Telegram ID raqamini yuboring:")


@admin_router.message(AdminStates.add_bot_admin, F.chat.type == ChatType.PRIVATE)
async def msg_add_bot_admin(message: Message, state: FSMContext):
    if not message.text or not message.text.isdigit():
        await message.answer("❗️ Faqat raqamli Telegram ID yuboring!")
        return
    ok = await db.add_bot_admin(int(message.text), message.from_user.id)
    await state.clear()
    await message.answer(
        "✅ Yangi admin qo'shildi!" if ok else "ℹ️ Bu foydalanuvchi allaqachon admin.",
        reply_markup=admin_main_kb(True),
    )


@admin_router.callback_query(F.data == "adm_del_admin")
async def cb_adm_del_admin(call: CallbackQuery, state: FSMContext):
    if call.from_user.id != OWNER_ID:
        return
    await state.set_state(AdminStates.del_bot_admin)
    await call.message.edit_text("🗑 O'chiriladigan adminning Telegram ID raqamini yuboring:")


@admin_router.message(AdminStates.del_bot_admin, F.chat.type == ChatType.PRIVATE)
async def msg_del_bot_admin(message: Message, state: FSMContext):
    if not message.text or not message.text.isdigit():
        return
    ok = await db.del_bot_admin(int(message.text))
    await state.clear()
    await message.answer(
        "✅ Admin o'chirildi!" if ok else "❌ Bunday admin topilmadi.",
        reply_markup=admin_main_kb(True),
    )


# --- BAZANI EKSPORT QILISH (CSV) ---

@admin_router.callback_query(F.data == "adm_export")
async def cb_adm_export(call: CallbackQuery):
    if not await db.is_bot_admin(call.from_user.id):
        return
    groups = await db.get_all_active_groups()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["chat_id", "title", "username", "added_at"])
    for g in groups:
        writer.writerow([g["chat_id"], g["title"], g["username"] or "", g["added_at"]])

    file = BufferedInputFile(buf.getvalue().encode("utf-8"), filename="active_groups.csv")
    await call.message.answer_document(file, caption=f"📥 Faol guruhlar ro'yxati ({len(groups)} ta)")
    await call.answer()


# ==============================================================================
# 10. GURUH MODERATSIYASI VA SOZLAMALARI HANDLERLARI
# ==============================================================================

@group_router.message(Command("settings"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_settings(message: Message, bot: Bot):
    assert message.from_user is not None
    await db.upsert_group(message.chat.id, message.chat.title or "Guruh", message.chat.username)
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        warn = await message.reply("⛔️ Sozlamalarni faqat guruh adminlari o'zgartira oladi!")
        asyncio.create_task(auto_delete_message(warn, 7))
        return

    cfg = await db.get_group(message.chat.id)
    assert cfg is not None
    await message.answer(
        f"⚙️ <b>{message.chat.title}</b> — Himoya sozlamalari:\n\n"
        "Kerakli funksiyalarni yoqing yoki o'chiring:",
        reply_markup=group_settings_kb(message.chat.id, cfg),
    )


@group_router.callback_query(F.data.startswith("gset:"))
async def cb_group_toggle(call: CallbackQuery, bot: Bot):
    _, chat_id_str, col = call.data.split(":")
    chat_id = int(chat_id_str)
    if not await is_group_admin(bot, chat_id, call.from_user.id):
        await call.answer("⛔️ Faqat guruh adminlari uchun!", show_alert=True)
        return
    await db.toggle_group_setting(chat_id, col)
    cfg = await db.get_group(chat_id)
    assert cfg is not None
    await call.message.edit_reply_markup(reply_markup=group_settings_kb(chat_id, cfg))
    await call.answer("✅ Saqlandi!")


@group_router.callback_query(F.data.startswith("gpunish:"))
async def cb_group_punish(call: CallbackQuery, bot: Bot):
    chat_id = int(call.data.split(":")[1])
    if not await is_group_admin(bot, chat_id, call.from_user.id):
        await call.answer("⛔️ Faqat guruh adminlari uchun!", show_alert=True)
        return
    cfg = await db.get_group(chat_id)
    assert cfg is not None
    new_p = "ban" if cfg["punishment"] == "mute" else "mute"
    await db.update_group_field(chat_id, "punishment", new_p)
    cfg["punishment"] = new_p
    await call.message.edit_reply_markup(reply_markup=group_settings_kb(chat_id, cfg))
    await call.answer(f"⚖️ Jazo turi: {new_p.upper()}")


@group_router.callback_query(F.data.startswith("gwarnlim:"))
async def cb_group_warn_limit(call: CallbackQuery, bot: Bot):
    chat_id = int(call.data.split(":")[1])
    if not await is_group_admin(bot, chat_id, call.from_user.id):
        await call.answer("⛔️ Faqat guruh adminlari uchun!", show_alert=True)
        return
    cfg = await db.get_group(chat_id)
    assert cfg is not None
    cycle = [1, 2, 3, 5]
    curr = cfg["warn_limit"]
    nxt = cycle[(cycle.index(curr) + 1) % len(cycle)] if curr in cycle else 3
    await db.update_group_field(chat_id, "warn_limit", nxt)
    cfg["warn_limit"] = nxt
    await call.message.edit_reply_markup(reply_markup=group_settings_kb(chat_id, cfg))
    await call.answer(f"⚠️ Ogohlantirish limiti: {nxt} ta")


@group_router.callback_query(F.data.startswith("gmutetime:"))
async def cb_group_mute_time(call: CallbackQuery, bot: Bot):
    chat_id = int(call.data.split(":")[1])
    if not await is_group_admin(bot, chat_id, call.from_user.id):
        await call.answer("⛔️ Faqat guruh adminlari uchun!", show_alert=True)
        return
    cfg = await db.get_group(chat_id)
    assert cfg is not None
    cycle = [15, 60, 360, 1440]
    curr = cfg["mute_minutes"]
    nxt = cycle[(cycle.index(curr) + 1) % len(cycle)] if curr in cycle else 60
    await db.update_group_field(chat_id, "mute_minutes", nxt)
    cfg["mute_minutes"] = nxt
    await call.message.edit_reply_markup(reply_markup=group_settings_kb(chat_id, cfg))
    await call.answer(f"⏱ Mute muddati: {nxt} daqiqa")


@group_router.callback_query(F.data.startswith("gstat:"))
async def cb_group_stat(call: CallbackQuery):
    chat_id = int(call.data.split(":")[1])
    st = await db.get_group_stats(chat_id)
    await call.answer(
        f"📊 Bugun tozalangan: {st['today']} ta\n🛡 Jami tozalangan: {st['total']} ta",
        show_alert=True,
    )


# --- GURUH ADMIN BUYRUQLARI (/warn, /mute, /ban, /addword, /whitelist) ---

@group_router.message(Command("addword"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_addword(message: Message, bot: Bot):
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.reply("Namuna: <code>/addword sotiladi</code>")
        return
    ok = await db.add_blacklist_word(message.chat.id, parts[1])
    await message.reply("✅ So'z guruh qora ro'yxatiga qo'shildi." if ok else "ℹ️ Bu so'z allaqachon mavjud.")


@group_router.message(Command("delword"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_delword(message: Message, bot: Bot):
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.reply("Namuna: <code>/delword sotiladi</code>")
        return
    ok = await db.del_blacklist_word(message.chat.id, parts[1])
    await message.reply("✅ So'z o'chirildi." if ok else "❌ Bunday so'z topilmadi.")


@group_router.message(Command("whitelist"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_whitelist(message: Message, bot: Bot):
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        wl = await db.get_whitelist(message.chat.id)
        wl_str = ", ".join(wl) if wl else "Bo'sh"
        await message.reply(f"✅ Oq ro'yxat: <code>{wl_str}</code>\nQo'shish: <code>/whitelist @kanalim</code>")
        return
    ok = await db.add_whitelist(message.chat.id, parts[1])
    await message.reply("✅ Oq ro'yxatga qo'shildi." if ok else "ℹ️ Allaqachon ro'yxatda bor.")


@group_router.message(Command("mute"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_mute(message: Message, bot: Bot):
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        return
    if not message.reply_to_message or not message.reply_to_message.from_user:
        await message.reply("❗️ Foydalanuvchi xabariga reply qilib yozing: <code>/mute 60</code>")
        return
    target = message.reply_to_message.from_user
    parts = (message.text or "").split()
    minutes = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 60
    until = datetime.now() + timedelta(minutes=minutes)
    try:
        await bot.restrict_chat_member(
            message.chat.id,
            target.id,
            permissions=ChatPermissions(can_send_messages=False),
            until_date=until,
        )
        await message.reply(f"🔇 <b>{target.full_name}</b> {minutes} daqiqaga cheklandi.")
    except TelegramBadRequest as e:
        await message.reply(f"❌ Xatolik: {e.message}")


@group_router.message(Command("unmute"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_unmute(message: Message, bot: Bot):
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        return
    if not message.reply_to_message or not message.reply_to_message.from_user:
        return
    target = message.reply_to_message.from_user
    try:
        await bot.restrict_chat_member(
            message.chat.id,
            target.id,
            permissions=ChatPermissions(
                can_send_messages=True,
                can_send_media_messages=True,
                can_send_other_messages=True,
            ),
        )
        await db.reset_warnings(message.chat.id, target.id)
        await message.reply(f"🔊 <b>{target.full_name}</b> cheklovdan chiqarildi.")
    except TelegramBadRequest as e:
        await message.reply(f"❌ Xatolik: {e.message}")


@group_router.message(Command("ban"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_ban(message: Message, bot: Bot):
    if not await is_group_admin(bot, message.chat.id, message.from_user.id):
        return
    if not message.reply_to_message or not message.reply_to_message.from_user:
        return
    target = message.reply_to_message.from_user
    try:
        await bot.ban_chat_member(message.chat.id, target.id)
        await message.reply(f"🚫 <b>{target.full_name}</b> guruhdan chiqarib yuborildi.")
    except TelegramBadRequest as e:
        await message.reply(f"❌ Xatolik: {e.message}")


@group_router.message(Command("stats"), F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def cmd_group_stats(message: Message):
    st = await db.get_group_stats(message.chat.id)
    await message.reply(
        f"📊 <b>Guruh himoya statistikasi:</b>\n\n"
        f"🗑 Bugun o'chirilgan reklamalar: <b>{st['today']}</b>\n"
        f"🛡 Jami o'chirilgan reklamalar: <b>{st['total']}</b>"
    )


# --- KIRDI-CHIQDI (SERVICE) XABARLARINI TOZALASH VA SALOMLASHISH ---

@group_router.message(
    F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}),
    F.content_type.in_({ContentType.NEW_CHAT_MEMBERS, ContentType.LEFT_CHAT_MEMBER}),
)
async def handle_service_messages(message: Message, bot: Bot):
    await db.upsert_group(message.chat.id, message.chat.title or "Guruh", message.chat.username)
    cfg = await db.get_group(message.chat.id)
    if not cfg:
        return

    if cfg["delete_service"]:
        try:
            await message.delete()
        except Exception:
            pass

    if message.new_chat_members and cfg["welcome_enabled"]:
        for member in message.new_chat_members:
            if member.is_bot:
                continue
            w_text = cfg["welcome_text"].replace("{name}", member.full_name).replace("{group}", message.chat.title or "")
            sent = await message.answer(w_text)
            asyncio.create_task(auto_delete_message(sent, 30))


# --- ASOSIY REKLAMA TOZALASH FILTRI ---

@group_router.message(F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))
async def handle_group_messages(message: Message, bot: Bot):
    if not message.from_user or message.from_user.is_bot:
        return

    chat_id = message.chat.id
    user = message.from_user

    # Guruhni bazada ro'yxatdan o'tkazish
    cfg = await db.get_group(chat_id)
    if not cfg:
        await db.upsert_group(chat_id, message.chat.title or "Guruh", message.chat.username)
        cfg = await db.get_group(chat_id)
        assert cfg is not None

    # Guruh adminlari va anonim adminlar tekshirilmaydi
    if message.sender_chat and message.sender_chat.id == chat_id:
        return
    if await is_group_admin(bot, chat_id, user.id):
        return

    blacklist = await db.get_blacklist_words(chat_id)
    whitelist = await db.get_whitelist(chat_id)

    reason = await detect_advertisement(message, cfg, blacklist, whitelist)
    if not reason:
        return

    # 1. Reklama xabarini o'chirish
    try:
        await message.delete()
    except Exception:
        return  # Botda o'chirish huquqi bo'lmasa

    # 2. Logga yozish va ogohlantirish qo'shish
    await db.log_deleted_ad(chat_id, user.id, reason)
    warns = await db.add_warning(chat_id, user.id)
    limit = cfg["warn_limit"]

    # 3. Limitga yetgan bo'lsa — Jazo qo'llash (Mute yoki Ban)
    if warns >= limit:
        await db.reset_warnings(chat_id, user.id)
        if cfg["punishment"] == "ban":
            try:
                await bot.ban_chat_member(chat_id, user.id)
                alert = await message.answer(
                    f"🚫 <b>{user.full_name}</b> reklama tarqatgani sababli ({limit}/{limit}) guruhdan chiqarib yuborildi!"
                )
            except Exception:
                alert = await message.answer(f"⚠️ <b>{user.full_name}</b> reklama tarqatdi! ({reason})")
        else:
            mins = cfg["mute_minutes"]
            until = datetime.now() + timedelta(minutes=mins)
            try:
                await bot.restrict_chat_member(
                    chat_id,
                    user.id,
                    permissions=ChatPermissions(can_send_messages=False),
                    until_date=until,
                )
                alert = await message.answer(
                    f"🔇 <b>{user.full_name}</b> reklama limiti ({limit}/{limit}) to'lgani uchun "
                    f"<b>{mins} daqiqaga</b> yozishdan cheklandi!"
                )
            except Exception:
                alert = await message.answer(f"⚠️ <b>{user.full_name}</b> reklama tarqatdi! ({reason})")
    else:
        alert = await message.answer(
            f"🛡 <b>{user.full_name}</b>, guruhda reklama tarqatish taqiqlangan!\n"
            f"📌 Sabab: <i>{reason}</i>\n"
            f"⚠️ Ogohlantirish: <b>{warns}/{limit}</b>"
        )

    asyncio.create_task(auto_delete_message(alert, cfg["auto_delete_sec"]))


# ==============================================================================
# 11. BOTNI ISHGA TUSHIRISH
# ==============================================================================

async def main():
    await db.connect()
    bot = Bot(
        token=BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher(storage=MemoryStorage())

    dp.include_router(admin_router)
    dp.include_router(user_router)
    dp.include_router(group_router)

    logger.info("AntiReklama Pro bot ishga tushdi...")
    try:
        await bot.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(bot)
    finally:
        await db.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())