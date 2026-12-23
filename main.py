# ==================================================
#              KING SMM USERBOT MANAGER
# ==================================================

import os
import asyncio
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)
import sqlite3
from collections import defaultdict

from dotenv import load_dotenv

from pyrogram import Client, filters, idle
from pyrogram.handlers import MessageHandler
from pyrogram.enums import ChatType, ChatMemberStatus
from pyrogram.errors import (
    FloodWait,
    SlowmodeWait,
    ChatWriteForbidden,
    ChatAdminRequired,
    UserBannedInChannel,
    ChannelPrivate,
)


# ==================================================
#                  CONFIGURATION
# ==================================================

load_dotenv()

API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH")
BOT_TOKEN = os.getenv("BOT_TOKEN")

if not API_ID or not API_HASH or not BOT_TOKEN:
    raise ValueError("Missing credentials in .env")

MIN_INTERVAL = 5            # minutes
MAX_INTERVAL = 10080        # 7 days
ADMIN_STATUSES = (ChatMemberStatus.OWNER, ChatMemberStatus.ADMINISTRATOR)

bot = Client(
    "KingManagerBot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN
)


# ==================================================
#                    DATABASE
# ==================================================

db = sqlite3.connect("king_users.db")

db.executescript("""
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    session_string TEXT NOT NULL,
    connected_id INTEGER NOT NULL,
    first_name TEXT
);
CREATE TABLE IF NOT EXISTS dm_settings (
    user_id INTEGER PRIMARY KEY,
    reply_text TEXT NOT NULL,
    enabled INTEGER DEFAULT 1
);
CREATE TABLE IF NOT EXISTS dm_replied (
    owner_id INTEGER,
    sender_id INTEGER,
    PRIMARY KEY (owner_id, sender_id)
);
CREATE TABLE IF NOT EXISTS group_settings (
    owner_id INTEGER,
    group_id INTEGER,
    group_name TEXT,
    message TEXT NOT NULL,
    interval INTEGER NOT NULL,
    enabled INTEGER DEFAULT 1,
    PRIMARY KEY (owner_id, group_id)
);
""")

# OLD DATABASE MIGRATION
columns = [row[1] for row in db.execute("PRAGMA table_info(dm_settings)")]
if "enabled" not in columns:
    db.execute("ALTER TABLE dm_settings ADD COLUMN enabled INTEGER DEFAULT 1")

db.commit()

try:
    os.chmod("king_users.db", 0o600)
except OSError:
    pass


# ==================================================
#          PER-USER STATE (MULTI USER SAFE)
# ==================================================

running_users = {}              # owner_id -> Client
pending = {}                    # owner_id -> current input flow
announce_tasks = {}             # (owner_id, group_id) -> Task
background_tasks = set()
user_locks = defaultdict(asyncio.Lock)


def run_in_background(coro):
    task = asyncio.create_task(coro)
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)
    return task


# ==================================================
#                USER CLIENT HELPERS
# ==================================================

async def ping_handler(client, message):

    msg = await message.reply_text("⚡ KING SYSTEM\n\n⏳ PINGING...")
    await asyncio.sleep(1)
    await msg.edit_text(
        "╭━━━ ⚡ KING SYSTEM ━━━╮\n"
        "┃\n"
        "┃ 🟢 STATUS: ACTIVE\n"
        "┃ 🚀 Userbot: Running\n"
        "┃ ⚡ Connection: Online\n"
        "┃ 👑 KING USERBOT\n"
        "┃\n"
        "╰━━━━━━━━━━━━━━━━━━╯"
    )


async def new_dm_handler(client, message):

    sender = message.from_user

    if not sender or sender.is_bot or sender.is_self or sender.id == 777000:
        return

    owner_id = client.owner_id

    setting = db.execute(
        "SELECT reply_text, enabled FROM dm_settings WHERE user_id=?",
        (owner_id,)
    ).fetchone()

    if not setting or not setting[1]:
        return

    # Pehle record karo, taaki ek saath 2 message par 2 reply na jaye
    cur = db.execute(
        "INSERT OR IGNORE INTO dm_replied (owner_id, sender_id) VALUES (?, ?)",
        (owner_id, sender.id)
    )
    db.commit()

    if cur.rowcount == 0:
        return

    try:
        await message.reply_text(setting[0])
    except Exception as e:
        db.execute(
            "DELETE FROM dm_replied WHERE owner_id=? AND sender_id=?",
            (owner_id, sender.id)
        )
        db.commit()
        print("DM Error:", type(e).__name__)


async def load_peers(user_client):
    """in_memory session ko group/channel IDs yaad dilata hai."""
    try:
        async for _ in user_client.get_dialogs():
            pass
    except Exception as e:
        print("DIALOG LOAD ERROR:", type(e).__name__)


async def connect_user(owner_id, session_string):
    """/add aur auto reconnect dono yahi use karte hain."""
    user_client = Client(
        name=f"king_user_{owner_id}",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=session_string,
        in_memory=True
    )
    user_client.owner_id = owner_id

    user_client.add_handler(MessageHandler(
        ping_handler,
        filters.command("ping", prefixes=".") & filters.me
    ))
    user_client.add_handler(MessageHandler(
        new_dm_handler,
        filters.private & filters.incoming & ~filters.service
    ))

    await user_client.start()

    try:
        me = await user_client.get_me()
        await load_peers(user_client)
    except BaseException:
        await user_client.stop()
        raise

    running_users[owner_id] = user_client
    return me


# ==================================================
#               ANNOUNCEMENT SCHEDULER
# ==================================================

def cancel_announcement(owner_id, group_id):
    task = announce_tasks.pop((owner_id, group_id), None)
    if task:
        task.cancel()


def cancel_all_announcements(owner_id):
    for key in [k for k in announce_tasks if k[0] == owner_id]:
        cancel_announcement(*key)


def start_announcement(owner_id, group_id):
    cancel_announcement(owner_id, group_id)
    announce_tasks[(owner_id, group_id)] = asyncio.create_task(
        announcement_loop(owner_id, group_id)
    )


async def announcement_loop(owner_id, group_id):

    while True:

        row = db.execute(
            "SELECT interval FROM group_settings "
            "WHERE owner_id=? AND group_id=? AND enabled=1",
            (owner_id, group_id)
        ).fetchone()

        if not row:
            return

        await asyncio.sleep(row[0] * 60)

        data = db.execute(
            "SELECT message FROM group_settings "
            "WHERE owner_id=? AND group_id=? AND enabled=1",
            (owner_id, group_id)
        ).fetchone()

        user_client = running_users.get(owner_id)

        if not data or not user_client:
            return

        try:
            await user_client.send_message(group_id, data[0])

        except (FloodWait, SlowmodeWait) as e:
            await asyncio.sleep(e.value)

        except (ChatWriteForbidden, ChatAdminRequired,
                UserBannedInChannel, ChannelPrivate) as e:
            db.execute(
                "UPDATE group_settings SET enabled=0 "
                "WHERE owner_id=? AND group_id=?",
                (owner_id, group_id)
            )
            db.commit()
            try:
                await bot.send_message(
                    owner_id,
                    f"🛑 Announcement band kar diya: `{group_id}`\n"
                    f"Reason: {type(e).__name__}"
                )
            except Exception:
                pass
            return

        except Exception as e:
            print(f"ANNOUNCE ERROR {owner_id}/{group_id}:", type(e).__name__)


# ==================================================
#                  BASIC COMMANDS
# ==================================================

@bot.on_message(filters.command("start") & filters.private)
async def start_cmd(client, message):

    await message.reply_text(
        "🔥 **WELCOME TO KING SMM MANAGER** 🔥\n\n"
        "📌 **DEVLOPER-@carlo_op**\n\n"
        "📌 **ACCOUNT**\n"
        "/add - Connect Telegram account\n"
        "/status - Check connection\n"
        "/remove - Disconnect account\n"
        "/channel - Channel request manager\n"
        "/cancel - Cancel current step\n\n"
        "📩 **DM AUTO REPLY**\n"
        "/dm - Set auto reply message\n"
        "/dmon - Enable auto reply\n"
        "/dmoff - Disable auto reply\n"
        "/dmstatus - Check auto reply status\n\n"
        "👥 **GROUP ANNOUNCEMENT**\n"
        "/group - Set group announcement\n"
        "/check - Check announcements\n"
        "/stop - Stop a group announcement\n"
        "/allstop - Stop all group announcements\n\n"
        "⚡ **Userbot Command:** `.ping`\n\n"
        "👑 **POWERED BY KING SMM**\n"
        "String Sennsion Lene Ke Liye Ye Bot Par Jaaye @sungofsenssion_bot"
    )


@bot.on_message(filters.command("add") & filters.private)
async def add_session_handler(client, message):

    owner_id = message.from_user.id
    parts = message.text.split(None, 1)

    if len(parts) < 2:
        return await message.reply_text("❌ Usage:\n/add YOUR_SESSION_STRING")

    session_string = parts[1].strip()

    # Session wala message sabse pehle delete karo
    try:
        await message.delete()
    except Exception:
        await message.reply_text("⚠️ Apna /add wala message khud delete karo.")

    async with user_locks[owner_id]:

        existing = db.execute(
            "SELECT 1 FROM users WHERE user_id=?", (owner_id,)
        ).fetchone()

        if existing or owner_id in running_users:
            return await message.reply_text(
                "⚠️ Account pehle se saved hai. Pehle /remove karo."
            )

        status = await message.reply_text("🔄 Connecting your account...")

        try:
            me = await connect_user(owner_id, session_string)

            db.execute(
                "INSERT INTO users "
                "(user_id, session_string, connected_id, first_name) "
                "VALUES (?, ?, ?, ?)",
                (owner_id, session_string, me.id, me.first_name or "User")
            )
            db.commit()

        except Exception as e:
            print("CONNECTION ERROR:", type(e).__name__)
            return await status.edit_text(
                "❌ **CONNECTION FAILED!**\n\n"
                f"Error: `{type(e).__name__}`"
            )

        await status.edit_text(
            "✅ **ACCOUNT CONNECTED!**\n\n"
            f"👤 Name: {me.first_name or 'User'}\n"
            f"🆔 Telegram ID: `{me.id}`\n"
            "🟢 Status: Online\n\n"
            "⚡ `.ping` is ready!"
        )


@bot.on_message(filters.command("status") & filters.private)
async def status_handler(client, message):

    owner_id = message.from_user.id

    data = db.execute(
        "SELECT connected_id, first_name FROM users WHERE user_id=?",
        (owner_id,)
    ).fetchone()

    if not data:
        return await message.reply_text("❌ No account connected. Use /add.")

    connection = "🟢 ONLINE" if owner_id in running_users else "🔴 OFFLINE"

    await message.reply_text(
        "👑 **YOUR ACCOUNT STATUS**\n\n"
        f"👤 Name: {data[1]}\n"
        f"🆔 ID: `{data[0]}`\n"
        f"📡 Status: {connection}"
    )


@bot.on_message(filters.command("remove") & filters.private)
async def remove_session_handler(client, message):

    owner_id = message.from_user.id

    async with user_locks[owner_id]:

        if not db.execute(
            "SELECT 1 FROM users WHERE user_id=?", (owner_id,)
        ).fetchone():
            return await message.reply_text("❌ No connected account.")

        pending.pop(owner_id, None)
        cancel_all_announcements(owner_id)

        user_client = running_users.pop(owner_id, None)
        if user_client:
            try:
                await user_client.stop()
            except Exception:
                pass

        db.execute("DELETE FROM users WHERE user_id=?", (owner_id,))
        db.execute("DELETE FROM dm_replied WHERE owner_id=?", (owner_id,))
        db.execute(
            "UPDATE group_settings SET enabled=0 WHERE owner_id=?",
            (owner_id,)
        )
        db.commit()

    await message.reply_text(
        "✅ **ACCOUNT DISCONNECTED!**\n\n"
        "Session removed. Announcements band kar diye."
    )


@bot.on_message(filters.command("cancel") & filters.private)
async def cancel_command(client, message):

    if pending.pop(message.from_user.id, None):
        await message.reply_text("❌ Cancelled.")
    else:
        await message.reply_text("ℹ️ Cancel karne ke liye kuch nahi hai.")


# ==================================================
#                  DM COMMANDS
# ==================================================

@bot.on_message(filters.command("dm") & filters.private)
async def dm_command(client, message):

    owner_id = message.from_user.id
    parts = message.text.split(maxsplit=1)

    if len(parts) < 2:
        return await message.reply_text(
            "👑 DM AUTO REPLY\n\nExample:\n/dm Hello! Thanks for messaging me."
        )

    db.execute(
        "INSERT INTO dm_settings (user_id, reply_text) VALUES (?, ?) "
        "ON CONFLICT(user_id) DO UPDATE SET reply_text=excluded.reply_text",
        (owner_id, parts[1])
    )
    db.commit()

    await message.reply_text("✅ DM Auto-Reply message saved!")


async def set_dm_enabled(message, value):

    cur = db.execute(
        "UPDATE dm_settings SET enabled=? WHERE user_id=?",
        (value, message.from_user.id)
    )
    db.commit()

    if cur.rowcount == 0:
        return await message.reply_text("❌ Pehle /dm se message set karo.")

    await message.reply_text(
        "✅ DM AUTO REPLY ON!" if value else "🛑 DM AUTO REPLY OFF!"
    )


@bot.on_message(filters.command("dmon") & filters.private)
async def dmon_command(client, message):
    await set_dm_enabled(message, 1)


@bot.on_message(filters.command("dmoff") & filters.private)
async def dmoff_command(client, message):
    await set_dm_enabled(message, 0)


@bot.on_message(filters.command("dmstatus") & filters.private)
async def dmstatus_command(client, message):

    result = db.execute(
        "SELECT enabled FROM dm_settings WHERE user_id=?",
        (message.from_user.id,)
    ).fetchone()

    status = "ON 🟢" if result and result[0] else "OFF 🔴"

    await message.reply_text(f"👑 DM AUTO REPLY STATUS\n\nStatus: {status}")


# ==================================================
#                 GROUP COMMANDS
# ==================================================

def parse_chat(value):
    return int(value) if value.lstrip("-").isdigit() else value


@bot.on_message(filters.command("group") & filters.private)
async def group_command(client, message):

    owner_id = message.from_user.id

    if len(message.command) < 2:
        return await message.reply_text(
            "👑 GROUP ANNOUNCEMENT\n\n"
            "Usage:\n/group GROUP_ID_OR_USERNAME\n\n"
            "Example:\n/group -100123456789\n/group @examplegroup"
        )

    user_client = running_users.get(owner_id)

    if not user_client:
        return await message.reply_text("❌ Pehle /add se account connect karo.")

    try:
        group = await user_client.get_chat(parse_chat(message.command[1]))

        if group.type not in (ChatType.GROUP, ChatType.SUPERGROUP):
            return await message.reply_text("❌ Ye valid group nahi hai.")

        member = await user_client.get_chat_member(group.id, "me")

        if member.status not in ADMIN_STATUSES:
            return await message.reply_text(
                "❌ Announcement ke liye aapko group admin hona chahiye."
            )

    except Exception as e:
        print("GROUP ERROR:", type(e).__name__)
        return await message.reply_text(
            f"❌ Group access nahi mila ({type(e).__name__})."
        )

    pending[owner_id] = {
        "flow": "group",
        "step": "message",
        "group_id": group.id,
        "group_name": group.title
    }

    await message.reply_text(
        "✅ GROUP SELECTED\n\n"
        f"👥 Name: {group.title}\n"
        f"🆔 ID: `{group.id}`\n\n"
        "Ab announcement message bhejo. (/cancel se band)"
    )


async def group_input(message, state):

    owner_id = message.from_user.id

    if state["step"] == "message":
        if len(message.text) > 3500:
            return await message.reply_text("❌ Message 3500 characters se chota rakho.")
        state["message"] = message.text
        state["step"] = "interval"
        return await message.reply_text(
            "✅ Message saved!\n\n"
            "Ab interval minutes mein bhejo.\n"
            f"Minimum: {MIN_INTERVAL} minutes\n\nExample: 10"
        )

    try:
        interval = int(message.text.strip())
    except ValueError:
        return await message.reply_text("❌ Sirf number bhejo. Example: 10")

    if not MIN_INTERVAL <= interval <= MAX_INTERVAL:
        return await message.reply_text(
            f"❌ Interval {MIN_INTERVAL} se {MAX_INTERVAL} minutes ke beech rakho."
        )

    if owner_id not in running_users:
        pending.pop(owner_id, None)
        return await message.reply_text("❌ Account offline hai.")

    db.execute(
        "INSERT INTO group_settings "
        "(owner_id, group_id, group_name, message, interval, enabled) "
        "VALUES (?, ?, ?, ?, ?, 1) "
        "ON CONFLICT(owner_id, group_id) DO UPDATE SET "
        "group_name=excluded.group_name, message=excluded.message, "
        "interval=excluded.interval, enabled=1",
        (owner_id, state["group_id"], state["group_name"],
         state["message"], interval)
    )
    db.commit()

    pending.pop(owner_id, None)
    start_announcement(owner_id, state["group_id"])

    await message.reply_text(
        "✅ GROUP ANNOUNCEMENT SAVED!\n\n"
        f"👥 Group: {state['group_name']}\n"
        f"🆔 ID: `{state['group_id']}`\n"
        f"⏱ Interval: {interval} minutes\n"
        "📊 Status: ON 🟢"
    )


@bot.on_message(filters.command("check") & filters.private)
async def check_command(client, message):

    rows = db.execute(
        "SELECT group_id, group_name, message, interval, enabled "
        "FROM group_settings WHERE owner_id=?",
        (message.from_user.id,)
    ).fetchall()

    if not rows:
        return await message.reply_text("❌ No group announcements found.")

    text = "👑 GROUP ANNOUNCEMENT DETAILS\n\n"

    for group_id, name, msg, interval, enabled in rows:

        block = (
            "━━━━━━━━━━━━━━━━━━\n"
            f"👥 Group Name: {name}\n"
            f"🆔 Group ID: `{group_id}`\n"
            f"💬 Message: {msg[:300]}\n"
            f"⏱ Interval: {interval} Minutes\n"
            f"📊 Status: {'ON 🟢' if enabled else 'OFF 🔴'}\n\n"
        )

        # Telegram ki 4096 character limit
        if len(text) + len(block) > 4000:
            await message.reply_text(text)
            text = ""

        text += block

    await message.reply_text(text)


@bot.on_message(filters.command("stop") & filters.private)
async def stop_command(client, message):

    owner_id = message.from_user.id

    if len(message.command) < 2:
        return await message.reply_text("Usage:\n/stop GROUP_ID")

    try:
        group_id = int(message.command[1])
    except ValueError:
        return await message.reply_text("❌ Valid numeric group ID bhejo.")

    result = db.execute(
        "UPDATE group_settings SET enabled=0 WHERE owner_id=? AND group_id=?",
        (owner_id, group_id)
    )
    db.commit()

    if result.rowcount == 0:
        return await message.reply_text("❌ Group setting nahi mili.")

    cancel_announcement(owner_id, group_id)

    await message.reply_text(
        f"🛑 GROUP ANNOUNCEMENT DISABLED!\n\n🆔 Group ID: `{group_id}`"
    )


@bot.on_message(filters.command("allstop") & filters.private)
async def allstop_command(client, message):

    owner_id = message.from_user.id

    db.execute(
        "UPDATE group_settings SET enabled=0 WHERE owner_id=?",
        (owner_id,)
    )
    db.commit()
    cancel_all_announcements(owner_id)

    await message.reply_text(
        "🛑 ALL GROUP ANNOUNCEMENTS DISABLED!\n\n"
        "✅ Your DM settings are unchanged."
    )


# ==================================================
#                  CHANNEL MANAGER
# ==================================================

@bot.on_message(filters.command("channel") & filters.private)
async def channel_command(client, message):

    user_id = message.from_user.id

    if len(message.command) < 2:
        return await message.reply_text(
            "👑 KING SMM CHANNEL MANAGER\n\n"
            "Usage:\n/channel @MyChannel\n/channel -100123456789\n\n"
            "Your account must be an admin with invite-users permission."
        )

    connected_client = running_users.get(user_id)

    if not connected_client:
        return await message.reply_text("❌ Connect your account first using /add.")

    status = await message.reply_text("🔄 Checking channel permissions...")

    try:
        channel = await connected_client.get_chat(parse_chat(message.command[1]))

        if channel.type != ChatType.CHANNEL:
            return await status.edit_text("❌ Please provide a Telegram channel.")

        member = await connected_client.get_chat_member(channel.id, "me")

        if member.status not in ADMIN_STATUSES:
            return await status.edit_text("❌ You are not a channel admin.")

        if member.status == ChatMemberStatus.ADMINISTRATOR:
            rights = member.privileges
            if rights is None or not rights.can_invite_users:
                return await status.edit_text(
                    "❌ Enable 'Invite Users' permission."
                )

    except Exception as e:
        return await status.edit_text(
            f"❌ CHANNEL ERROR\n\n{type(e).__name__}: {str(e)[:250]}"
        )

    pending[user_id] = {
        "flow": "channel",
        "step": "quantity",
        "channel_id": channel.id,
        "channel_title": channel.title
    }

    await status.edit_text(
        "👑 KING SMM\n\n📢 CHANNEL CONNECTED\n\n"
        f"Channel: {channel.title}\nID: {channel.id}\n\n"
        "How many requests should be approved?\n"
        "Example: 50\nMaximum: 9999"
    )


async def approve_requests(client_, progress, channel_id, title, ids):

    approved = failed = 0

    for target_id in ids:

        for attempt in range(3):
            try:
                await client_.approve_chat_join_request(channel_id, target_id)
                approved += 1
                break
            except FloodWait as e:
                await asyncio.sleep(e.value + 1)
            except Exception:
                failed += 1
                break
        else:
            failed += 1

        # /remove ho gaya ho to ruk jao
        if not client_.is_connected:
            break

    await progress.edit_text(
        "👑 KING SMM APPROVAL REPORT\n\n"
        f"📢 Channel: {title}\n"
        f"✅ Approved: {approved}\n"
        f"❌ Failed: {failed}\n"
        f"📋 Total: {len(ids)}"
    )


async def channel_input(message, state):

    user_id = message.from_user.id
    connected_client = running_users.get(user_id)

    if not connected_client:
        pending.pop(user_id, None)
        return await message.reply_text("❌ Connected account offline.")

    text = message.text.strip()

    if state["step"] == "quantity":

        if not text.isdecimal() or not 1 <= int(text) <= 9999:
            return await message.reply_text("❌ 1 se 9999 ke beech number bhejo.")

        quantity = int(text)
        state["step"] = "loading"

        try:
            ids = []
            async for request in connected_client.get_chat_join_requests(
                state["channel_id"], limit=quantity
            ):
                ids.append(request.user.id)
                if len(ids) >= quantity:
                    break

        except Exception as e:
            pending.pop(user_id, None)
            return await message.reply_text(
                f"❌ Request fetch error:\n{type(e).__name__}: {str(e)[:250]}"
            )

        # Beech mein /cancel ya naya command aa gaya
        if pending.get(user_id) is not state:
            return

        if not ids:
            pending.pop(user_id, None)
            return await message.reply_text("ℹ️ No pending requests found.")

        state["pending_ids"] = ids
        state["step"] = "confirm"

        return await message.reply_text(
            "👑 KING SMM CONFIRMATION\n\n"
            f"📢 Channel: {state['channel_title']}\n"
            f"🎯 Requested: {quantity}\n"
            f"📥 Available: {len(ids)}\n\n"
            "Send YES to approve.\nSend NO to cancel."
        )

    if state["step"] == "confirm":

        answer = text.lower()

        if answer not in ("yes", "no"):
            return await message.reply_text("Send YES or NO.")

        pending.pop(user_id, None)

        if answer == "no":
            return await message.reply_text("❌ Approval cancelled.")

        progress = await message.reply_text("🔄 Approving...")

        # Background mein, taaki dusre users ka bot na ruke
        run_in_background(approve_requests(
            connected_client, progress, state["channel_id"],
            state["channel_title"], state["pending_ids"]
        ))


# ==================================================
#        ONE TEXT ROUTER (GROUP + CHANNEL INPUT)
# ==================================================

@bot.on_message(filters.private & filters.text & ~filters.regex(r"^/"))
async def text_router(client, message):

    state = pending.get(message.from_user.id)

    if not state:
        return

    if state["flow"] == "group":
        await group_input(message, state)
    else:
        await channel_input(message, state)


# ==================================================
#                  AUTO RECONNECT
# ==================================================

async def reconnect_one(user_id, session_string):

    async with user_locks[user_id]:

        # Is beech user ne /remove kiya ho
        if user_id in running_users or not db.execute(
            "SELECT 1 FROM users WHERE user_id=?", (user_id,)
        ).fetchone():
            return

        try:
            await connect_user(user_id, session_string)
        except Exception as e:
            print(f"❌ Reconnect failed for {user_id}: {type(e).__name__}")
            return

        groups = db.execute(
            "SELECT group_id FROM group_settings "
            "WHERE owner_id=? AND enabled=1",
            (user_id,)
        ).fetchall()

        for (group_id,) in groups:
            start_announcement(user_id, group_id)

        print(f"✅ User {user_id} reconnected!")


async def auto_reconnect():

    saved = db.execute(
        "SELECT user_id, session_string FROM users"
    ).fetchall()

    await asyncio.gather(*(reconnect_one(*row) for row in saved))
#=======server==========
import os, threading
from http.server import BaseHTTPRequestHandler, HTTPServer

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Bot is running")

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

def run_server():
    port = int(os.environ.get("PORT", 10000))
    HTTPServer(("0.0.0.0", port), Handler).serve_forever()

threading.Thread(target=run_server, daemon=True).start()

# ==================================================
#                       MAIN
# ==================================================

async def main():

    await bot.start()
    print("👑 KING SMM MANAGER ONLINE!")

    try:
        await auto_reconnect()
        print("✅ ALL CONNECTIONS CHECKED!")
        try:
            await idle()
        except TypeError:
            pass

    finally:
        for task in list(announce_tasks.values()) + list(background_tasks):
            task.cancel()

        for user_client in list(running_users.values()):
            try:
                await user_client.stop()
            except Exception:
                pass

        running_users.clear()

        try:
            await bot.stop()
        except Exception:
            pass

        db.close()


if __name__ == "__main__":
    # asyncio.run() naya loop banata hai aur Pyrogram handlers atak jate hain
    loop.run_until_complete(main())
