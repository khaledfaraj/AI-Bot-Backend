from telethon import TelegramClient, events
from telethon.tl.functions.messages import SetTypingRequest
from telethon.tl.types import SendMessageTypingAction, SendMessageCancelAction
from telethon.sessions import StringSession
from supabase import create_client, Client, acreate_client, AsyncClient
from dotenv import load_dotenv
import os
import asyncio
import re
import time
from datetime import datetime, timezone

import threading

from session_crypto import decrypt_text_safe
import ai_engine

load_dotenv()

# Silence noisy library logs
import logging
logging.getLogger("telethon").setLevel(logging.ERROR)
logging.getLogger("httpx").setLevel(logging.ERROR)

# NOTE: this file's standalone health-check HTTP server was removed here.
# Now that this module is imported by server.py and run inside the same
# process, server.py's own FastAPI app (and its single port / /health
# route) is what Render pings — a second server trying to bind the same
# $PORT from inside this module would crash with "address already in use".

# ─────────────────────────────────────────────────────────────────────────
# 🕒 Stale-message guard (Flush Pending Updates)
# ─────────────────────────────────────────────────────────────────────────
# Records the moment THIS process came up. Any message whose own send
# timestamp is from before this moment was queued up by Telegram while
# the bot was offline (manual replies, downtime, etc.) — and Telethon
# will hand ALL of those to the handler in a burst the instant it
# reconnects. Combined with the 30-second freshness check inside
# handle_message(), this stops the "wakes up and blasts replies to
# everyone who messaged while I was away" behavior.
PROCESS_START_TIME = datetime.now(timezone.utc)
MAX_MESSAGE_AGE_SECONDS = 30

supabase: Client = create_client(
    os.getenv('SUPABASE_URL'),
    os.getenv('SUPABASE_KEY')
)

# user_states[bot_id][sender_id] = current menu state
user_states = {}

REPLY_DELAY   = 3   # seconds before every auto-reply
POLL_INTERVAL = 300  # seconds — now just a SAFETY NET; Supabase Realtime
                      # (below) is what actually starts newly-activated bots
                      # within ~1 second. If a realtime event is ever missed
                      # (brief network drop, etc.), this catches it within
                      # 5 minutes worst case instead of leaving a bot dead.

# =============================================================================
# Bot Registry  — tracks every running Telethon client
# =============================================================================
# {bot_id: {'client': TelegramClient, 'phone': str, 'bot_name': str}}
_registry: dict = {}
_registry_lock  = threading.Lock()


# ============================================
# Helper: send with delay
# ============================================
# ── Watermark ────────────────────────────────────────────────────────────
# Lives in code only (never stored in customers' message texts in the DB).
# Keep this identical to WATERMARK_TEXT in whatsapp_bot.py.
WATERMARK_TEXT = "Powered by AutoChat  ⚡ https://bit.ly/4B58hs3"


def apply_watermark(text: str, watermark_on: bool = True) -> str:
    """Append the watermark to the end of a reply when watermark_on is True."""
    if not watermark_on:
        return text
    return f"{text.rstrip()}\n\n{WATERMARK_TEXT}"


async def send_delayed(event, text, delay=REPLY_DELAY, watermark=True):
    # Single choke point for EVERY outgoing reply (welcome + all menu
    # sections), so the watermark is applied here and nowhere else.
    await asyncio.sleep(delay)
    await event.respond(apply_watermark(text, watermark))


# ============================================
# Parse welcome_message into menu sections
# ============================================
def parse_numbot_menu(welcome_message):
    menu_data = {
        'welcome':   '',
        'main_menu': {},
        'section_1': [],   # bullet list
        'section_2': [],   # bullet list
        'section_3': '',   # raw string (bullets OR free text)
        'section_4': '',   # raw string
    }
    _s3_lines: list = []
    _s4_lines: list = []

    lines = welcome_message.split('\n')
    current_section = None
    welcome_lines = []
    in_main_menu = False
    main_menu_ended = False

    for line in lines:
        line = line.strip()

        # ── Detect start of Main Menu block ──────────────────────
        if '📱 Main Menu:' in line or 'Main Menu:' in line:
            in_main_menu = True
            current_section = 'main'
            continue

        # ── Collect greeting (before Main Menu) ──────────────────
        if not in_main_menu and line and '====' not in line:
            welcome_lines.append(line)

        # ── Parse main menu items (1️⃣ 2️⃣ 3️⃣ 4️⃣ WITHOUT ➕) ─────
        if in_main_menu and not main_menu_ended:
            if '➕' in line:
                main_menu_ended = True
                # fall through so this line is checked as a section header
            else:
                if line.startswith('1️⃣') or line.startswith('1 '):
                    item = re.sub(r'^1[️⃣\s]*[→-]?\s*', '', line).strip()
                    if item: menu_data['main_menu']['1'] = item
                elif line.startswith('2️⃣') or line.startswith('2 '):
                    item = re.sub(r'^2[️⃣\s]*[→-]?\s*', '', line).strip()
                    if item: menu_data['main_menu']['2'] = item
                elif line.startswith('3️⃣') or line.startswith('3 '):
                    item = re.sub(r'^3[️⃣\s]*[→-]?\s*', '', line).strip()
                    if item: menu_data['main_menu']['3'] = item
                elif line.startswith('4️⃣') or line.startswith('4 '):
                    item = re.sub(r'^4[️⃣\s]*[→-]?\s*', '', line).strip()
                    if item: menu_data['main_menu']['4'] = item
                elif line.startswith('===='):
                    main_menu_ended = True
                continue

        # ── Detect section headers (ALL must have ➕) ─────────────
        # FIX: section 3 now correctly detected with ➕ (was broken before)
        if   '1️⃣➕' in line or '1️⃣ +' in line:
            current_section = 'section_1'; continue
        elif '2️⃣➕' in line or '2️⃣ +' in line:
            current_section = 'section_2'; continue
        elif '3️⃣➕' in line or '3️⃣ +' in line:          # ← FIXED (was wrong before)
            current_section = 'section_3'; continue
        elif '4️⃣➕' in line or '4️⃣ +' in line:
            current_section = 'section_4'; continue
        elif '📋 Options:' in line or line.startswith('===='):
            current_section = 'options'; continue

        # ── Parse bullet items per section ────────────────────────
        if current_section == 'section_1' and line.startswith('•'):
            menu_data['section_1'].append(line.replace('•', '').strip())
        elif current_section == 'section_2' and line.startswith('•'):
            menu_data['section_2'].append(line.replace('•', '').strip())
        elif current_section == 'section_3' and line:
            _s3_lines.append(line)
        elif current_section == 'section_4' and line and '====' not in line and 'Options' not in line:
            _s4_lines.append(line)

    menu_data['section_3'] = '\n'.join(_s3_lines).strip()
    menu_data['section_4'] = '\n'.join(_s4_lines).strip()
    menu_data['welcome']   = '\n'.join(welcome_lines).strip()
    return menu_data


# ============================================
# Send sections (with real names from menu_data)
# ============================================
async def send_main_menu(event, menu_data):
    text = ''
    if menu_data['welcome']:
        text += menu_data['welcome'] + '\n\n'
    text += '📱 Main Menu:\n\n'
    for k in ['1', '2', '3', '4']:
        if k in menu_data['main_menu']:
            text += f"{k}️⃣ {menu_data['main_menu'][k]}\n"
    text += '\n📌 Choose a number to continue'
    await send_delayed(event, text, watermark=menu_data.get('watermark', True))


async def send_section_1(event, menu_data):
    name = menu_data['main_menu'].get('1', 'Services')
    text = f"1️⃣ {name}:\n\n"
    for item in menu_data['section_1']:
        text += f"• {item}\n"
    text += "\n📋 Options:\n"
    for k, n in [('2','2'),('3','3'),('4','4')]:
        if menu_data['main_menu'].get(k):
            text += f"{k} → {menu_data['main_menu'][k]}\n"
    text += "0 → Back to Main Menu\n"
    await send_delayed(event, text, watermark=menu_data.get('watermark', True))


async def send_section_2(event, menu_data):
    name = menu_data['main_menu'].get('2', 'Prices')
    text = f"2️⃣ {name}:\n\n"
    for item in menu_data['section_2']:
        text += f"• {item}\n"
    text += "\n📋 Options:\n"
    for k, n in [('3','3'),('4','4')]:
        if menu_data['main_menu'].get(k):
            text += f"{k} → {menu_data['main_menu'][k]}\n"
    text += "0 → Back to Main Menu\n"
    await send_delayed(event, text, watermark=menu_data.get('watermark', True))


async def send_section_3(event, menu_data):
    name = menu_data['main_menu'].get('3', 'Booking')
    body = menu_data.get('section_3', '').strip()
    if not body:
        body = "📋 Please leave us your booking details."
    text  = f"3️⃣ {name}:\n\n{body}\n\n"
    if menu_data['main_menu'].get('4'):
        text += f"📋 Options:\n4 → {menu_data['main_menu']['4']}\n"
    text += "0 → Back to Main Menu\n"
    await send_delayed(event, text, watermark=menu_data.get('watermark', True))


async def send_section_4(event, menu_data):
    name = menu_data['main_menu'].get('4', 'Customer Service')
    body = menu_data.get('section_4', '').strip()
    if not body:
        body = "🕐 Please wait, someone is going to contact you soon..."
    text  = f"4️⃣ {name}:\n\n{body}\n\n📋 Options:\n0 → Back to Main Menu\n"
    await send_delayed(event, text, watermark=menu_data.get('watermark', True))


# ============================================
# Create one bot handler for a single record
# ============================================
# =============================================================================
# "typing…" indicator
# =============================================================================
# While a reply is being prepared (Gemini thinking, or the human-like REPLY_DELAY
# of the welcome/number bots) the customer sees "typing…" in the chat. It starts
# in the BACKGROUND (never delays the reply), is refreshed every few seconds
# (Telegram clears it after ~5 s), and is cleared when the reply has been sent —
# even if something fails.
#
# These bots are Telethon user sessions (MTProto), so the equivalent of the Bot
# API's sendChatAction is messages.SetTypingRequest. Telethon's own
# `client.action()` is not used on purpose: it can raise while entering, only
# swallows ConnectionError, has no time cap, and does not handle overlapping
# messages in the same chat.

TYPING_REFRESH_SECONDS = 4     # Telegram's "typing…" lasts ~5 s, so re-send before that
TYPING_MAX_SECONDS     = 60    # safety cap: never keep "typing…" alive longer than this

_typing_count: dict = {}       # (bot_id, chat_id) -> replies currently being prepared
_typing_bg_tasks: set = set()  # keeps fire-and-forget tasks alive until they finish
_typing_error_logged = False   # log the first typing error only (not one per refresh)


class _TypingIndicator:
    """
        async with _TypingIndicator(client, event, bot_id):
            ...prepare and send the reply...

    Never raises and never blocks the reply: all Telegram calls happen in a
    background task and every error is swallowed (logged once per process)."""

    def __init__(self, client, event, bot_id, enabled: bool = True):
        self.client, self.event = client, event
        self.key = (str(bot_id), getattr(event, 'chat_id', None))
        self.enabled = bool(enabled)
        self._task = None
        self._peer = None
        self._typing_requested = False     # becomes True once a "typing" request was attempted

    async def _send(self, action) -> None:
        global _typing_error_logged
        try:
            if isinstance(action, SendMessageTypingAction):
                self._typing_requested = True
            if self._peer is None:
                # Usually already cached from the incoming update; resolved here
                # (in the background) so it can never delay the reply.
                self._peer = await self.event.get_input_chat()
            await self.client(SetTypingRequest(peer=self._peer, action=action))
        except Exception as e:      # CancelledError is not an Exception subclass → still propagates
            if not _typing_error_logged:
                _typing_error_logged = True
                print(f"[Telegram] ⚠ typing indicator unavailable ({e}) — replies are unaffected; "
                      "further typing errors are not logged")

    async def _keep_typing(self) -> None:
        started = time.monotonic()
        while time.monotonic() - started < TYPING_MAX_SECONDS:
            await self._send(SendMessageTypingAction())
            await asyncio.sleep(TYPING_REFRESH_SECONDS)

    async def __aenter__(self):
        if not self.enabled:
            return self
        _typing_count[self.key] = _typing_count.get(self.key, 0) + 1
        self._task = asyncio.create_task(self._keep_typing())      # runs in the background
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if not self.enabled:
            return False
        if self._task is not None:
            self._task.cancel()
        remaining = _typing_count.get(self.key, 1) - 1
        if remaining <= 0:
            _typing_count.pop(self.key, None)
            # Last reply for this chat is done → clear "typing…" (only if one was ever
            # requested: a reply that finishes instantly never needs clearing).
            # Fire and forget.
            if self._typing_requested:
                task = asyncio.create_task(self._send(SendMessageCancelAction()))
                _typing_bg_tasks.add(task)
                task.add_done_callback(_typing_bg_tasks.discard)
        else:
            _typing_count[self.key] = remaining
        return False


async def _dispatch_reply(event, bot_id, sender_id, msg_text, row, phone) -> None:
    """Choose the reply for this bot's type (AI / welcome / number menu) and send it.
    Split out of the handler so that all three bot types run inside the same
    "typing…" indicator."""
    # watermark: TRUE (or missing/NULL) -> append; only an explicit FALSE
    # in the DB turns it off (flip it manually after a customer upgrades).
    watermark_on    = row.get('watermark') is not False
    bot_type        = row.get('bot_type', 'welcome_bot')
    welcome_message = row.get('welcome_message', '')
    state           = user_states[bot_id].get(sender_id, 'main')

    print(f"[Bot {phone}] 📋 Type: {bot_type} | State: {state}")

    # ── AI BOT (Gemini, customer's own key) ─────────────────────
    # Must come before the welcome/number-bot logic: anything that is not
    # 'welcome_bot' falls through to the number-bot menu below.
    if bot_type == 'ai_bot':
        started = time.monotonic()
        reply = await ai_engine.generate_reply(
            bot_id         = bot_id,
            sender_id      = sender_id,
            user_text      = msg_text,
            encrypted_key  = row.get('gemini_api_key'),
            company_info   = welcome_message,
            role           = row.get('ai_role'),
            tone           = row.get('ai_tone'),
            human_contact  = row.get('ai_human_contact') or '',
            memory_enabled = row.get('ai_memory_enabled') is not False,
        )
        if reply is None:       # empty/media-only message, or sender over the rate limit
            return
        # Gemini already took a moment — only wait out the REMAINING part of
        # the usual human-like delay instead of stacking a full extra one.
        remaining = max(0.0, REPLY_DELAY - (time.monotonic() - started))
        await send_delayed(event, reply, delay=remaining, watermark=watermark_on)
        return

    # ── WELCOME BOT ─────────────────────────────────────────────
    if bot_type == 'welcome_bot':
        await send_delayed(event, welcome_message, watermark=watermark_on)
        return

    # ── NUMBER BOT — Universal Navigation (identical to WhatsApp) ──
    menu_data = parse_numbot_menu(welcome_message)
    menu_data['watermark'] = watermark_on

    _sections = {
        '1': ('section_1', send_section_1),
        '2': ('section_2', send_section_2),
        '3': ('section_3', send_section_3),
        '4': ('section_4', send_section_4),
    }

    # Rule 1: 1/2/3/4 → jump to that section from ANYWHERE
    if msg_text in _sections:
        new_state, fn = _sections[msg_text]
        if msg_text in menu_data['main_menu']:
            user_states[bot_id][sender_id] = new_state
            await fn(event, menu_data)
        else:
            user_states[bot_id][sender_id] = 'main'
            await send_main_menu(event, menu_data)
        return

    # Rule 2: 0 or greeting keywords → reset to main menu
    if msg_text == '0' or msg_text.lower() in ['start', 'hi', 'hello', '/start', 'hey', 'help']:
        user_states[bot_id][sender_id] = 'main'
        await send_main_menu(event, menu_data)
        return

    # Rule 3: first message OR any unknown input → show main menu
    user_states[bot_id][sender_id] = 'main'
    await send_main_menu(event, menu_data)


def make_handler(bot_record):
    bot_id = bot_record.get('id')
    encrypted_session = bot_record.get('Send Code', '')
    session_string    = decrypt_text_safe(encrypted_session, context=f"bot {bot_id}")
    api_id            = bot_record.get('API ID', '')
    api_hash          = bot_record.get('API Hash', '')
    phone             = bot_record.get('Phone Number', 'unknown')

    try:
        api_id_int = int(str(api_id).strip())
    except (ValueError, TypeError):
        print(f"[Bot {phone}] ✗ Invalid API ID: {api_id!r}")
        return None
    # ── FIX 10: catch_up=False (Telethon's closest equivalent to
    # "drop_pending_updates") tells Telethon not to proactively fetch the
    # update backlog via getDifference on reconnect. Note this is a
    # secondary hardening measure, NOT the main fix — Telegram can still
    # push queued messages as normal incoming updates the instant the
    # connection re-opens regardless of this flag, which is exactly why
    # the timestamp filter in handle_message() above is what actually
    # stops the burst-reply behavior.
    client = TelegramClient(
        StringSession(session_string), api_id_int, str(api_hash).strip(),
        catch_up=False,
    )

    if bot_id not in user_states:
        user_states[bot_id] = {}

    @client.on(events.NewMessage(incoming=True))
    async def handle_message(event):
        # ── FIX 2: Private messages ONLY — ignore all groups ───────
        if not event.is_private:
            return

        # ── FIX 9: Stale-message guard (Timestamp Filter) ──────────
        # event.message.date is timezone-aware UTC — exactly when Telegram's
        # servers received the message, not when we happen to process it.
        # Skip anything sent before this bot process started, OR anything
        # older than MAX_MESSAGE_AGE_SECONDS — this is what stops a burst
        # of hours-old messages (queued while the bot was stopped/offline)
        # from all getting auto-replies the moment the bot reconnects.
        msg_time = event.message.date
        if msg_time < PROCESS_START_TIME:
            print(f"[Bot {phone}] ⏭ skipping message from before bot start ({msg_time.isoformat()})")
            return
        age_seconds = (datetime.now(timezone.utc) - msg_time).total_seconds()
        if age_seconds > MAX_MESSAGE_AGE_SECONDS:
            print(f"[Bot {phone}] ⏭ skipping stale message ({age_seconds:.0f}s old)")
            return

        # ── FIX 5: sender can legitimately be None (deleted account,
        # certain channel-relayed messages) — guard before touching it.
        sender = await event.get_sender()
        if sender is None:
            return
        if getattr(sender, 'bot', False):
            return

        sender_id   = sender.id
        sender_name = getattr(sender, 'first_name', 'User') or 'User'
        msg_text    = (event.message.text or "").strip()

        print(f"[Bot {phone}] 📨 {sender_name}: {msg_text!r}")

        # ── FIX 4: Safe DB fetch — no .single() crash ──────────────
        # .single() raises PGRST116 when 0 rows found; use .limit(1) instead
        #
        # ── FIX 6: run the (synchronous!) supabase-py call in a worker
        # thread. supabase-py's .execute() does blocking network I/O.
        # Calling it directly inside this async handler freezes the
        # ENTIRE asyncio event loop — meaning every other Telegram bot
        # running in this same process stalls until this one DB call
        # returns. asyncio.to_thread() moves the blocking call off the
        # event loop so other bots keep responding while this waits.
        try:
            result = await asyncio.to_thread(
                lambda: supabase.table('telegram_bot')
                    .select('id, welcome_message, bot_type, status, watermark, gemini_api_key, ai_role, ai_tone, ai_human_contact, ai_memory_enabled')
                    .eq('id', bot_id)
                    .limit(1)
                    .execute()
            )
        except Exception as e:
            print(f"[Bot {phone}] ❌ DB error: {e}")
            return

        if not result.data:
            print(f"[Bot {phone}] ⚠️ Record not found for id={bot_id}")
            return

        row = result.data[0]
        if row.get('status') != 'active':
            print(f"[Bot {phone}] ⏸️ Bot is no longer active")
            return

        # ── "typing…" while the reply is prepared, for every bot type ─────────
        # (an AI bot has nothing to answer for a media-only message, so no typing there)
        show_typing = not (row.get('bot_type') == 'ai_bot' and not msg_text)
        async with _TypingIndicator(client, event, bot_id, enabled=show_typing):
            await _dispatch_reply(event, bot_id, sender_id, msg_text, row, phone)

    return client


# =============================================================================
# Bot Lifecycle Helpers
# =============================================================================

async def _start_bot(rec: dict) -> bool:
    """
    Starts a single Telegram bot from a Supabase record.
    Idempotent — skips bots already in the registry.
    Returns True if started successfully.
    """
    bot_id   = str(rec.get('id'))
    bot_name = rec.get('bot_name', 'Unknown')
    phone    = rec.get('Phone Number', 'unknown')

    with _registry_lock:
        if bot_id in _registry:
            return False  # already running

    session_string = (rec.get('Send Code') or '').strip()
    if not session_string:
        print(f"  ⚠  {bot_name}: no session string (pending verification)")
        return False

    api_id   = rec.get('API ID', '')
    api_hash = rec.get('API Hash', '')

    # Robust check: handle both int and string from Supabase
    if not str(api_id).strip() or not str(api_hash).strip():
        print(f"  ✗ Missing API ID or Hash for {bot_name}")
        return False

    try:
        client = make_handler(rec)
        if client is None:
            return False

        # ── FIX 7: client.start() on an invalid/corrupted StringSession
        # (no phone/code_callback given) can hang waiting for interactive
        # login input that will never come — freezing this coroutine
        # forever and, since _sync_bots() awaits _start_bot() directly,
        # blocking every other bot from starting or syncing too. A
        # timeout turns a permanent hang into a loud, recoverable failure.
        try:
            await asyncio.wait_for(client.start(), timeout=30)
        except asyncio.TimeoutError:
            print(f"  ✗ {bot_name} ({phone}): login timed out — session is likely invalid/expired")
            try:
                await client.disconnect()
            except Exception:
                pass
            return False

        with _registry_lock:
            _registry[bot_id] = {
                'client':   client,
                'phone':    phone,
                'bot_name': bot_name,
            }

        # Run bot in background task — does not block the polling loop
        asyncio.create_task(_run_bot_until_disconnected(bot_id, client))
        print(f"  ▶  {bot_name} | {phone} | Type: {rec.get('bot_type','?')}")
        return True

    except Exception as e:
        print(f"  ✗ Failed to start {bot_name} ({phone}): {e}")
        return False


async def _run_bot_until_disconnected(bot_id: str, client: TelegramClient) -> None:
    """
    Runs a bot's connection until it drops (network blip, ISP/MTProto
    filtering, Telegram terminating the session, etc.), then cleans up
    the registry entry.

    ── FIX 8 (the main cause of "bot silently stops replying") ──
    Previously nothing removed `bot_id` from `_registry` when the
    connection died. `_start_bot()` refuses to (re)start a bot that's
    already in `_registry`, so once a bot disconnected even once it
    stayed marked as "running" forever and was never retried — the
    only fix was restarting the whole process. Clearing it here lets
    the next `_sync_bots()` poll (≤ POLL_INTERVAL seconds later) bring
    it back automatically.
    """
    try:
        await client.run_until_disconnected()
    finally:
        with _registry_lock:
            _registry.pop(bot_id, None)
        user_states.pop(bot_id, None)
        print(f"  ⚠  Bot {bot_id} disconnected — will retry on next poll (≤{POLL_INTERVAL}s)")


async def _stop_bot(bot_id: str) -> None:
    """
    Disconnects a running bot and removes it from the registry.
    """
    with _registry_lock:
        entry = _registry.pop(bot_id, None)

    if entry is None:
        return

    bot_name = entry.get('bot_name', bot_id[:8])
    phone    = entry.get('phone', '')
    try:
        await entry['client'].disconnect()
    except Exception:
        pass
    user_states.pop(bot_id, None)
    print(f"  ■  {bot_name} | {phone} stopped")


async def _sync_bots() -> None:
    """
    Polls Supabase and reconciles the running bot registry:
      - New active bots with sessions  → start them
      - Bots that became inactive/deleted → stop them
    """
    try:
        # ── FIX 6 (same class as above): this poll runs every 30s and
        # was blocking the whole event loop — meaning ALL running bots
        # would freeze for the duration of this one query. Off-load it.
        response = await asyncio.to_thread(
            lambda: supabase.table('telegram_bot')
                .select('*')
                .eq('status', 'active')
                .eq('platform', 'telegram')
                .execute()
        )
    except Exception as e:
        print(f"  ✗ Supabase poll error: {e}")
        return

    active_ids = set()
    if response.data:
        total = len(response.data)
        bots_with_session = [r for r in response.data if (r.get('Send Code') or '').strip()]
        if total != len(bots_with_session):
            print(f"  ⚠  {total - len(bots_with_session)} bot(s) skipped (no session)")
        for rec in bots_with_session:
            bot_id = str(rec.get('id'))
            active_ids.add(bot_id)
            await _start_bot(rec)  # no-op if already running

    # Stop bots that disappeared (deleted or deactivated)
    with _registry_lock:
        running_ids = list(_registry.keys())

    for bot_id in running_ids:
        if bot_id not in active_ids:
            await _stop_bot(bot_id)


async def _polling_loop() -> None:
    """
    Async background task: polls Supabase every POLL_INTERVAL seconds.
    Runs inside the main asyncio event loop alongside all active bots.
    Now a safety net behind the realtime listener — see
    _start_realtime_listener() below for the primary, fast path.
    """
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        await _sync_bots()
        with _registry_lock:
            count = len(_registry)
        if count:
            print(f"  ↻  Poll: {count} bot(s) active")


def _extract_new_record(payload: dict):
    """
    Supabase Realtime payloads for postgres_changes carry the changed row
    under slightly different keys depending on client/library version
    (seen in the wild: payload['data']['record'], payload['record'],
    payload['new']). This tries the common shapes rather than assuming
    one, and returns None if none match — see the warning printed in
    _start_realtime_listener()'s callback when that happens.
    """
    for key_path in (('data', 'record'), ('record',), ('new',), ('data', 'new')):
        node = payload
        try:
            for k in key_path:
                node = node[k]
            if node:
                return node
        except (KeyError, TypeError):
            continue
    return None


async def _start_realtime_listener() -> None:
    """
    Subscribes to Postgres changes on the telegram_bot table (filtered to
    platform=telegram) via Supabase Realtime, so a newly-activated bot
    starts within ~1 second instead of waiting for the next poll.

    REQUIRES a one-time manual step in the Supabase dashboard: enable
    Replication for the `telegram_bot` table (Database → Replication →
    toggle it on), or run:
        alter publication supabase_realtime add table telegram_bot;
    Nothing else in the database needs to change — same table, same rows,
    same SUPABASE_URL/SUPABASE_KEY env vars already in use.

    If this fails to connect for any reason (network hiccup, older
    supabase-py version without acreate_client, etc.), it logs a warning
    and the bot keeps running fine on POLL_INTERVAL polling alone —
    this is an enhancement, not a hard dependency.
    """
    try:
        realtime_client: AsyncClient = await acreate_client(
            os.getenv('SUPABASE_URL'), os.getenv('SUPABASE_KEY')
        )
    except Exception as e:
        print(f"⚠  Realtime listener could not start ({e}) — relying on {POLL_INTERVAL}s polling only")
        return

    async def _on_change(payload: dict) -> None:
        try:
            record = _extract_new_record(payload)
            if record is None:
                print(f"⚠  Realtime: unrecognized payload shape, ignoring: {payload!r}")
                return
            if record.get('platform') != 'telegram' or record.get('status') != 'active':
                return
            bot_id = record.get('id')
            if not bot_id:
                return
            with _registry_lock:
                already_running = bot_id in _registry
            if already_running:
                return
            print(f"⚡ Realtime: bot {bot_id} activated — starting now")
            await _start_bot(record)
        except Exception as e:
            print(f"⚠  Realtime callback error: {e}")

    channel = realtime_client.channel('telegram-bot-changes')
    channel.on_postgres_changes(
        '*', schema='public', table='telegram_bot',
        filter='platform=eq.telegram',
        callback=lambda payload: asyncio.create_task(_on_change(payload)),
    )
    await channel.subscribe()
    print("📡 Realtime listener active — new Telegram bots will start within ~1s of activation")


# =============================================================================
# Run ALL active Telegram bots  (Dynamic SaaS mode)
# =============================================================================

async def run_all_bots() -> None:
    # Initial sync — start all bots already active in Supabase
    await _sync_bots()

    with _registry_lock:
        count = len(_registry)

    if count == 0:
        print("  ⚠  No bots started yet — waiting for new activations\n")
    else:
        print(f"\n  {count} bot(s) live | {REPLY_DELAY}s delay | Private only")

    print("=" * 55)

    # Launch the realtime listener (fast path) and the polling loop
    # (safety net) as concurrent background tasks.
    asyncio.create_task(_start_realtime_listener())
    asyncio.create_task(_polling_loop())

    # Keep the event loop alive indefinitely
    await asyncio.Event().wait()


# =============================================================================
# Main
# =============================================================================
if __name__ == '__main__':
    print("\n" + "=" * 55)
    print("🤖  TELEGRAM AUTO-REPLY BOT")
    print("=" * 55)
    print(f"⏱️  Delay        : {REPLY_DELAY}s")
    print(f"🔒  Groups       : IGNORED")
    print(f"🔄  DB refresh   : every message")
    print(f"↻   Poll interval: {POLL_INTERVAL}s")
    print("=" * 55 + "\n")
    try:
        asyncio.run(run_all_bots())
    except KeyboardInterrupt:
        print("\n  Shutting down...")

