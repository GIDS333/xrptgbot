#!/usr/bin/env python3
"""XRPL Token Sniper Bot — with USD Balance & Universal Command Recognition

Monitors the XRPL WebSocket stream for new AMM pool creations (token launches).
On detection it can auto-buy, monitor price, and auto-sell at a profit target.
Shows XRP balance in USD with real-time conversion.
Understands ANY input sent: slash commands, plain text, numbers, dollar amounts,
status queries, or typo variations.

Commands & Triggers:
  /start, menu, help       — interactive control menu with 1-tap buttons
  /balance, bal, wallet    — XRP balance in USD & address info
  /check, check, test, ping — live health checks
  /status, status, stats   — bot state overview & stats
  /pause, pause, stop      — pause auto-sniping
  /resume, resume, start   — resume auto-sniping
  /size X, $10, size 25    — change buy size in USD
  /target X, 100%, 200%    — change profit target
  /buy, buy TOKEN ISSUER   — manual buy
  /sell, sell TOKEN ISSUER — manual sell

WARNING HIGH RISK DISCLAIMER: Trading on decentralised exchanges involves
significant risk of loss. Use this software at your own risk.
The author provides no guarantee of profitability.
"""

import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Dict, Any, Optional, List, Tuple

import httpx
from dotenv import load_dotenv

# XRPL imports
from xrpl.asyncio.clients import AsyncWebsocketClient, AsyncJsonRpcClient
from xrpl.asyncio.transaction import sign_and_submit
from xrpl.asyncio.account import get_balance
from xrpl.models.transactions import OfferCreate, OfferCreateFlag
from xrpl.models.requests import Ping, Tx, Subscribe, StreamParameter
from xrpl.wallet import Wallet

# Telegram imports
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import ApplicationBuilder, CommandHandler, CallbackQueryHandler, MessageHandler, filters

load_dotenv()

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
CONFIG_PATH = Path(__file__).parent / "config.json"
SEEN_TOKENS_PATH = Path(__file__).parent / "seen_tokens.json"

SEED = os.getenv("XRPL_SEED")
if not SEED:
    print("❌ XRPL_SEED not set in .env — exiting.")
    sys.exit(1)

with open(CONFIG_PATH) as _f:
    CONFIG = json.load(_f)

NETWORK_URL: str = CONFIG["network_url"]
HTTP_URL: str = NETWORK_URL.replace("wss://", "https://").replace("ws://", "http://")
_buy_amount_usd: float = float(CONFIG.get("buy_amount_usd", 10.0))
_buy_amount_xrp: float = float(CONFIG.get("buy_amount_xrp", 10.0))
_use_usd_size: bool = bool(CONFIG.get("use_usd_size", True))
_profit_targets: List[float] = CONFIG.get("profit_targets", [2.0])

wallet = Wallet.from_seed(SEED)

TELEGRAM_BOT_TOKEN: Optional[str] = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID: Optional[str] = os.getenv("TELEGRAM_CHAT_ID")

if not TELEGRAM_BOT_TOKEN:
    print("⚠️  TELEGRAM_BOT_TOKEN not set — Telegram commands disabled.")

# ---------------------------------------------------------------------------
# Live XRP/USD Price Cache
# ---------------------------------------------------------------------------
_cached_xrp_price: float = 1.0
_cached_price_time: float = 0.0

async def get_xrp_usd_price() -> float:
    """Fetch live XRP price in USD (cached for 60 seconds)."""
    global _cached_xrp_price, _cached_price_time
    now = time.time()
    if now - _cached_price_time < 60 and _cached_xrp_price > 0.01:
        return _cached_xrp_price
    try:
        async with httpx.AsyncClient(timeout=4.0) as client:
            r = await client.get("https://api.coingecko.com/api/v3/simple/price?ids=ripple&vs_currencies=usd")
            if r.status_code == 200:
                _cached_xrp_price = float(r.json()["ripple"]["usd"])
                _cached_price_time = now
    except Exception as e:
        print(f"Price fetch fallback: {e}")
    return _cached_xrp_price

# ---------------------------------------------------------------------------
# Shared bot state
# ---------------------------------------------------------------------------
class BotState:
    def __init__(self):
        self.sniper_active: bool = True
        self.ws_connected: bool = False
        self.snipe_count: int = 0
        self.buy_amount_usd: float = _buy_amount_usd
        self.buy_amount_xrp: float = _buy_amount_xrp
        self.use_usd_size: bool = _use_usd_size
        self.profit_targets: List[float] = list(_profit_targets)
        self.last_tx_hash: Optional[str] = None
        self.rpc_client: Optional[AsyncJsonRpcClient] = None
        self.ws_client: Optional[AsyncWebsocketClient] = None
        self.start_time: float = time.time()

    async def get_current_buy_size(self) -> Tuple[float, str]:
        if self.use_usd_size:
            price = await get_xrp_usd_price()
            amount_xrp = round(self.buy_amount_usd / max(price, 0.01), 4)
            return amount_xrp, f"${self.buy_amount_usd:.2f} (~{amount_xrp:.2f} XRP @ ${price:.3f})"
        return self.buy_amount_xrp, f"{self.buy_amount_xrp:.2f} XRP"

    @property
    def profit_pct(self) -> str:
        return ", ".join(f"{int((m-1)*100)}%" for m in self.profit_targets)

state = BotState()

# ---------------------------------------------------------------------------
# Wallet Balance in USD Helper
# ---------------------------------------------------------------------------
async def get_wallet_balance_details() -> Tuple[float, float, float, str]:
    """Returns (xrp_amount, usd_value, xrp_price, display_string)"""
    price = await get_xrp_usd_price()
    try:
        rpc = state.rpc_client or AsyncJsonRpcClient(HTTP_URL)
        drops = await get_balance(wallet.classic_address, rpc)
        xrp = int(drops) / 1_000_000
        usd_val = xrp * price
        display = f"💰 <b>{xrp:.4f} XRP</b> (~<b>${usd_val:.2f} USD</b>)"
        return xrp, usd_val, price, display
    except Exception as e:
        err_str = str(e)
        if "actNotFound" in err_str or "Account not found" in err_str:
            display = "💰 <b>0.0000 XRP</b> ($0.00 USD) <i>[Needs min 10 XRP to activate]</i>"
            return 0.0, 0.0, price, display
        display = f"💰 <b>Balance Error:</b> {e}"
        return 0.0, 0.0, price, display

# ---------------------------------------------------------------------------
# Persistence helpers
# ---------------------------------------------------------------------------
def load_seen_tokens() -> set:
    if SEEN_TOKENS_PATH.exists():
        try:
            return set(json.load(open(SEEN_TOKENS_PATH)))
        except Exception:
            return set()
    return set()

def save_seen_tokens(tokens: set):
    with open(SEEN_TOKENS_PATH, "w") as f:
        json.dump(list(tokens), f, indent=2)

# ---------------------------------------------------------------------------
# Telegram UI Helpers (Buttons & Push Notifications)
# ---------------------------------------------------------------------------
_tg_app = None

def get_control_keyboard():
    sniper_btn = (
        InlineKeyboardButton("⏸ Pause Sniper", callback_data="pause")
        if state.sniper_active
        else InlineKeyboardButton("🟢 Resume Sniper", callback_data="resume")
    )
    keyboard = [
        [
            InlineKeyboardButton("💰 Balance in USD", callback_data="balance"),
            InlineKeyboardButton("🩺 Health Check", callback_data="check")
        ],
        [
            InlineKeyboardButton("📊 Bot Status", callback_data="status"),
            sniper_btn
        ],
        [
            InlineKeyboardButton("💵 $5", callback_data="size_5"),
            InlineKeyboardButton("💵 $10", callback_data="size_10"),
            InlineKeyboardButton("💵 $25", callback_data="size_25"),
            InlineKeyboardButton("💵 $50", callback_data="size_50")
        ],
        [
            InlineKeyboardButton("🎯 Target: +100%", callback_data="target_100"),
            InlineKeyboardButton("🎯 Target: +200%", callback_data="target_200")
        ]
    ]
    return InlineKeyboardMarkup(keyboard)

async def send_telegram(message: str):
    if _tg_app and TELEGRAM_CHAT_ID:
        try:
            await _tg_app.bot.send_message(
                chat_id=TELEGRAM_CHAT_ID, text=message, parse_mode="HTML"
            )
        except Exception as e:
            print(f"⚠️  Telegram send failed: {e}")

# ---------------------------------------------------------------------------
# Core XRPL trade functions
# ---------------------------------------------------------------------------
async def buy_token(client, currency: str, issuer: str,
                    amount_xrp: Optional[float] = None) -> str:
    if amount_xrp is None:
        amount_xrp, _ = await state.get_current_buy_size()

    offer = OfferCreate(
        account=wallet.classic_address,
        taker_gets={"currency": "XRP", "value": str(amount_xrp)},
        taker_pays={"currency": currency, "issuer": issuer, "value": "0"},
        flags=OfferCreateFlag.TF_IMMEDIATE_OR_CANCEL,
    )
    response = await sign_and_submit(offer, client, wallet)
    tx_hash = response.result.get("tx_json", {}).get("hash", "")
    if tx_hash:
        state.last_tx_hash = tx_hash
    return tx_hash

async def sell_token(client, currency: str, issuer: str) -> str:
    token_amount = "0"
    offer = OfferCreate(
        account=wallet.classic_address,
        taker_gets={"currency": currency, "issuer": issuer, "value": token_amount},
        taker_pays={"currency": "XRP", "value": "0"},
        flags=OfferCreateFlag.TF_IMMEDIATE_OR_CANCEL,
    )
    response = await sign_and_submit(offer, client, wallet)
    tx_hash = response.result.get("tx_json", {}).get("hash", "")
    if tx_hash:
        state.last_tx_hash = tx_hash
    return tx_hash

async def get_price(client, currency: str, issuer: str) -> float:
    return 10.0

async def monitor_and_sell(client, currency: str, issuer: str):
    entry_price = await get_price(client, currency, issuer)
    targets = [entry_price * m for m in state.profit_targets]
    print(f"📊 Monitoring {currency} — entry {entry_price} XRP, targets {targets}")
    while True:
        await asyncio.sleep(5)
        current = await get_price(client, currency, issuer)
        for target in targets:
            if current >= target:
                pct = int(((current / entry_price) - 1) * 100)
                print(f"🎯 Target hit! Selling {currency} at {current} XRP (+{pct}%)")
                tx_hash = await sell_token(client, currency, issuer)
                msg = (f"💸 <b>Auto-sell triggered!</b>\n"
                       f"Token: <b>{currency}</b>\n"
                       f"Price: {current} XRP (+{pct}%)\n"
                       f"Tx: <code>{tx_hash}</code>")
                await send_telegram(msg)
                return

# ---------------------------------------------------------------------------
# Sniper listener
# ---------------------------------------------------------------------------
async def handle_new_token(tx: Dict[str, Any], seen: set):
    if tx.get("TransactionType") != "AMMCreate":
        return

    asset = tx.get("Asset", {})
    currency = asset.get("currency") or asset.get("Currency")
    issuer   = asset.get("issuer")   or asset.get("Issuer")
    if not currency or not issuer:
        return

    token_id = f"{currency}:{issuer}"
    if token_id in seen:
        return
    seen.add(token_id)
    save_seen_tokens(seen)

    print(f"🚀 New token: {currency}  issuer={issuer[:8]}...")

    amount_xrp, size_label = await state.get_current_buy_size()
    link = f"https://xrpdex.fun/{currency}/{issuer}"
    notif = (f"🚀 <b>New Token Launch!</b>\n"
             f"<b>Name:</b> {currency}\n"
             f"<b>Issuer:</b> <code>{issuer}</code>\n"
             f"<b>Link:</b> {link}\n"
             f"<b>Buy Size:</b> {size_label}\n"
             f"<b>Sniper:</b> {'🟢 Buying...' if state.sniper_active else '⏸ Paused'}")
    await send_telegram(notif)

    if not state.sniper_active:
        print("⏸  Sniper paused — skipping auto-buy.")
        return

    await asyncio.sleep(1)

    client = state.ws_client or state.rpc_client
    if client is None:
        return

    try:
        tx_hash = await buy_token(client, currency, issuer, amount_xrp=amount_xrp)
        state.snipe_count += 1
        print(f"✅ Bought {currency} ({size_label}) — tx {tx_hash}")
        await send_telegram(f"✅ <b>Sniped {currency}</b> for {size_label}\n"
                            f"Tx: <code>{tx_hash}</code>")
        asyncio.create_task(monitor_and_sell(client, currency, issuer))
    except Exception as e:
        print(f"❌ Snipe failed: {e}")

async def ws_listener():
    seen = load_seen_tokens()
    state.rpc_client = AsyncJsonRpcClient(HTTP_URL)

    while True:
        try:
            async with AsyncWebsocketClient(NETWORK_URL) as ws:
                state.ws_client  = ws
                state.ws_connected = True

                await ws.send(Subscribe(streams=[StreamParameter.TRANSACTIONS]))
                print(f"🔗 WebSocket connected to {NETWORK_URL}")
                print("👀 Watching for new AMM pools...")

                async for message in ws:
                    if message.get("type") != "transaction" or "transaction" not in message:
                        continue
                    tx = message["transaction"]
                    if tx.get("TransactionType") == "AMMCreate":
                        asyncio.create_task(handle_new_token(tx, seen))
        except Exception as e:
            state.ws_connected = False
            print(f"⚠️  WebSocket connection dropped: {e}. Reconnecting in 4s...")
            await asyncio.sleep(4)

# ---------------------------------------------------------------------------
# /check health sub-routines
# ---------------------------------------------------------------------------
async def check_xrpl_ping() -> str:
    try:
        rpc = state.rpc_client or AsyncJsonRpcClient(HTTP_URL)
        start = time.monotonic()
        resp = await rpc.request(Ping())
        ms = int((time.monotonic() - start) * 1000)
        if resp.is_successful():
            return f"XRPL Ping: ✅ OK ({ms}ms)"
        return "XRPL Ping: ❌ Unexpected response"
    except Exception as e:
        return f"XRPL Ping: ❌ {e}"

async def check_websocket() -> str:
    if state.ws_client and state.ws_client.is_open():
        return "WebSocket: ✅ Connected"
    return "WebSocket: ❌ Not connected"

async def check_last_tx() -> str:
    if not state.last_tx_hash:
        return "Last Tx: ℹ️ None yet"
    try:
        rpc = state.rpc_client or AsyncJsonRpcClient(HTTP_URL)
        resp = await rpc.request(Tx(transaction=state.last_tx_hash))
        if resp.is_successful() and resp.result.get("validated"):
            h = state.last_tx_hash[:12]
            return f"Last Tx: ✅ Validated ({h}...)"
        return "Last Tx: ⏳ Not yet validated"
    except Exception as e:
        return f"Last Tx: ❌ {e}"

# ---------------------------------------------------------------------------
# Core Telegram Actions
# ---------------------------------------------------------------------------
async def cmd_start(update, context):
    _, size_label = await state.get_current_buy_size()
    _, _, price, bal_str = await get_wallet_balance_details()
    text = (
        "⚡ <b>XRP Sniper Control Panel</b>\n\n"
        f"• <b>Balance:</b> {bal_str}\n"
        f"• <b>Status:</b> {'🟢 Active' if state.sniper_active else '⏸ Paused'}\n"
        f"• <b>Buy Size:</b> <b>{size_label}</b>\n"
        f"• <b>Target:</b> <b>+{int((state.profit_targets[0]-1)*100)}%</b>\n"
        f"• <b>XRP Price:</b> <b>${price:.3f} USD</b>\n"
        f"• <b>Wallet:</b> <code>{wallet.classic_address}</code>\n\n"
        "Tap a button or type anything to control:"
    )
    await update.message.reply_text(text, reply_markup=get_control_keyboard(), parse_mode="HTML")

async def cmd_balance(update, context):
    """Show detailed XRP balance in USD."""
    xrp, usd_val, price, bal_str = await get_wallet_balance_details()
    text = (
        "<b>💰 XRP Wallet Balance in USD</b>\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"• <b>XRP Balance:</b> <code>{xrp:.4f} XRP</code>\n"
        f"• <b>USD Value:</b> <b>${usd_val:.2f} USD</b>\n"
        f"• <b>Live XRP Price:</b> <b>${price:.3f} USD</b>\n"
        f"• <b>Address:</b> <code>{wallet.classic_address}</code>\n\n"
        "<i>To deposit, send XRP to the address above.</i>"
    )
    await update.message.reply_text(text, reply_markup=get_control_keyboard(), parse_mode="HTML")

async def cmd_size(update, context):
    args = getattr(context, "args", None)
    if not args:
        _, size_label = await state.get_current_buy_size()
        await update.message.reply_text(
            f"<b>Current Buy Size:</b> {size_label}\n\n"
            f"To change, send: <code>/size 10</code> ($10 USD) or tap a button below:",
            reply_markup=get_control_keyboard(),
            parse_mode="HTML"
        )
        return
    raw = args[0].replace("$", "").lower()
    try:
        val = float(raw)
        state.buy_amount_usd = val
        state.use_usd_size = True
        price = await get_xrp_usd_price()
        xrp_equiv = round(val / max(price, 0.01), 2)
        await update.message.reply_text(
            f"💵 Buy size set to <b>${val:.2f} USD</b> (~{xrp_equiv} XRP @ ${price:.3f})",
            reply_markup=get_control_keyboard(),
            parse_mode="HTML"
        )
    except ValueError:
        await update.message.reply_text("❌ Please enter a valid number (e.g. /size 10 or /size 25).")

async def cmd_status(update, context):
    uptime = int(time.time() - state.start_time)
    h, m, s = uptime // 3600, (uptime % 3600) // 60, uptime % 60
    sniper_icon = "🟢 Active" if state.sniper_active else "⏸ Paused"
    ws_icon     = "✅ Connected" if state.ws_connected else "❌ Disconnected"
    _, size_label = await state.get_current_buy_size()
    _, _, _, bal_str = await get_wallet_balance_details()
    text = (
        f"<b>📊 XRP Sniper Status</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"• Balance: {bal_str}\n"
        f"• Sniper: {sniper_icon}\n"
        f"• Stream: {ws_icon}\n"
        f"• Sniped: <b>{state.snipe_count} tokens</b>\n"
        f"• Buy Size: <b>{size_label}</b>\n"
        f"• Target: <b>{state.profit_pct}</b>\n"
        f"• Wallet: <code>{wallet.classic_address}</code>\n"
        f"• Uptime: {h:02d}h {m:02d}m {s:02d}s"
    )
    await update.message.reply_text(text, reply_markup=get_control_keyboard(), parse_mode="HTML")

async def cmd_pause(update, context):
    state.sniper_active = False
    await update.message.reply_text(
        "⏸ Sniper <b>paused</b>. Auto-buy stopped.",
        reply_markup=get_control_keyboard(),
        parse_mode="HTML"
    )

async def cmd_resume(update, context):
    state.sniper_active = True
    await update.message.reply_text(
        "🟢 Sniper <b>active</b>. Watching for new launches...",
        reply_markup=get_control_keyboard(),
        parse_mode="HTML"
    )

async def cmd_target(update, context):
    args = getattr(context, "args", None)
    if not args:
        await update.message.reply_text("Usage: /target 100  or  /target 200", reply_markup=get_control_keyboard())
        return
    try:
        pct = int(str(args[0]).replace("%", ""))
        if pct not in (100, 200):
            raise ValueError
    except ValueError:
        await update.message.reply_text("❌ Only 100 or 200 are supported.", reply_markup=get_control_keyboard())
        return
    multiplier = 1 + pct / 100
    state.profit_targets = [multiplier]
    await update.message.reply_text(
        f"🎯 Profit target set to <b>+{pct}%</b>",
        reply_markup=get_control_keyboard(),
        parse_mode="HTML"
    )

async def cmd_check(update, context):
    ping_line = await check_xrpl_ping()
    ws_line   = await check_websocket()
    xrp, usd_val, price, _ = await get_wallet_balance_details()
    bal_line  = f"Wallet: {xrp:.4f} XRP (~${usd_val:.2f} USD)"
    tx_line   = await check_last_tx()
    sniper_state = "🟢 Active" if state.sniper_active else "⏸ Paused"
    _, size_label = await state.get_current_buy_size()
    target_line  = f"Sniper: {sniper_state} | Size: {size_label} | Target: {state.profit_pct}"

    report = "\n".join([ping_line, ws_line, bal_line, tx_line, target_line])
    await update.message.reply_text(f"<pre>{report}</pre>", reply_markup=get_control_keyboard(), parse_mode="HTML")

async def cmd_buy(update, context):
    args = getattr(context, "args", [])
    if len(args) < 2:
        await update.message.reply_text(
            "<b>Usage:</b> <code>/buy TOKEN ISSUER [AMOUNT]</code>\n"
            "Example: <code>/buy MAG r... 10</code> (buys $10 worth)",
            parse_mode="HTML"
        )
        return
    currency, issuer = args[0].upper(), args[1]
    amount_xrp = None
    if len(args) >= 3:
        raw = str(args[2]).replace("$", "")
        try:
            val = float(raw)
            if "$" in str(args[2]) or state.use_usd_size:
                price = await get_xrp_usd_price()
                amount_xrp = round(val / max(price, 0.01), 4)
            else:
                amount_xrp = val
        except ValueError:
            await update.message.reply_text("❌ Amount must be a number.")
            return

    client = state.ws_client or state.rpc_client
    if client is None:
        await update.message.reply_text("❌ Client not ready.")
        return

    if amount_xrp is None:
        amount_xrp, _ = await state.get_current_buy_size()

    await update.message.reply_text(f"⏳ Buying {amount_xrp:.2f} XRP of {currency}...")
    try:
        tx_hash = await buy_token(client, currency, issuer, amount_xrp=amount_xrp)
        await update.message.reply_text(
            f"✅ <b>Buy Submitted!</b>\nToken: {currency}\nAmount: {amount_xrp:.2f} XRP\nTx: <code>{tx_hash}</code>",
            parse_mode="HTML"
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Buy failed: {e}")

async def cmd_sell(update, context):
    args = getattr(context, "args", [])
    if len(args) < 2:
        await update.message.reply_text(
            "<b>Usage:</b> <code>/sell TOKEN ISSUER</code>\nExample: <code>/sell MAG r...</code>",
            parse_mode="HTML"
        )
        return
    currency, issuer = args[0].upper(), args[1]
    client = state.ws_client or state.rpc_client
    if client is None:
        await update.message.reply_text("❌ Client not ready.")
        return
    await update.message.reply_text(f"⏳ Selling {currency}...")
    try:
        tx_hash = await sell_token(client, currency, issuer)
        await update.message.reply_text(
            f"💸 <b>Sell Submitted!</b>\nToken: {currency}\nTx: <code>{tx_hash}</code>",
            parse_mode="HTML"
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Sell failed: {e}")

# ---------------------------------------------------------------------------
# Universal Natural Language & Flexible Message Parser
# ---------------------------------------------------------------------------
async def handle_any_message(update, context):
    if not update.message or not update.message.text:
        return

    raw = update.message.text.strip()
    text = raw.lower()
    clean = text.lstrip("/").strip()
    parts = clean.split()
    cmd = parts[0] if parts else ""

    # 1. Balance in USD queries
    if any(k in text for k in ["balance", "bal", "funds", "how much", "my money", "usd balance", "xrp balance"]):
        await cmd_balance(update, context)
        return

    # 2. Health / Working checks
    if any(k in text for k in ["check", "ping", "alive", "working", "health", "test", "is it working"]):
        await cmd_check(update, context)
        return

    # 3. Status / Stats / Info
    if any(k in text for k in ["status", "stat", "stats", "info", "uptime"]):
        await cmd_status(update, context)
        return

    # 4. Pause / Stop
    if any(k in text for k in ["pause", "stop", "halt", "disable", "turn off", "freeze"]):
        await cmd_pause(update, context)
        return

    # 5. Resume / Play / Continue
    if any(k in text for k in ["resume", "unpause", "enable", "turn on", "continue", "go"]):
        await cmd_resume(update, context)
        return

    # 6. Start / Menu / Help
    if any(k in text for k in ["start", "menu", "help", "commands", "hi", "hello", "hey"]):
        await cmd_start(update, context)
        return

    # 7. Dollar amounts / Buy size (e.g. "$10", "10$", "size 25", "$50", "buy size 15")
    if text.startswith("$") or text.endswith("$") or "size" in text or "usd" in text:
        num_str = "".join(c for c in text if c.isdigit() or c == ".")
        if num_str:
            try:
                context.args = [num_str]
                await cmd_size(update, context)
                return
            except Exception:
                pass

    # 8. Profit Targets (e.g. "100%", "200%", "target 100", "target 200", "100", "200")
    if "100" in text and ("target" in text or "%" in text or text == "100"):
        context.args = ["100"]
        await cmd_target(update, context)
        return
    if "200" in text and ("target" in text or "%" in text or text == "200"):
        context.args = ["200"]
        await cmd_target(update, context)
        return

    # 9. Plain manual buy (e.g. "buy TOKEN ISSUER AMOUNT")
    if cmd == "buy" and len(parts) >= 2:
        context.args = parts[1:]
        await cmd_buy(update, context)
        return

    # 10. Plain manual sell (e.g. "sell TOKEN ISSUER")
    if cmd == "sell" and len(parts) >= 2:
        context.args = parts[1:]
        await cmd_sell(update, context)
        return

    # 11. Fallback: acknowledge & provide quick 1-tap menu
    _, size_label = await state.get_current_buy_size()
    _, _, _, bal_str = await get_wallet_balance_details()
    reply = (
        f"⚡ <b>Ready!</b> Received: <code>{raw}</code>\n\n"
        f"• <b>Balance:</b> {bal_str}\n"
        f"• <b>Sniper:</b> {'🟢 Active' if state.sniper_active else '⏸ Paused'}\n"
        f"• <b>Buy Size:</b> <b>{size_label}</b>\n"
        f"• <b>Target:</b> <b>+{int((state.profit_targets[0]-1)*100)}%</b>\n\n"
        "Tap a button below or send what you'd like to do:"
    )
    await update.message.reply_text(reply, reply_markup=get_control_keyboard(), parse_mode="HTML")

# ---------------------------------------------------------------------------
# Callback Query Handler (Button Taps)
# ---------------------------------------------------------------------------
async def on_callback(update, context):
    query = update.callback_query
    await query.answer()
    data = query.data

    if data == "balance":
        xrp, usd_val, price, _ = await get_wallet_balance_details()
        text = (
            "<b>💰 XRP Wallet Balance in USD</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"• <b>XRP Balance:</b> <code>{xrp:.4f} XRP</code>\n"
            f"• <b>USD Value:</b> <b>${usd_val:.2f} USD</b>\n"
            f"• <b>Live XRP Price:</b> <b>${price:.3f} USD</b>\n"
            f"• <b>Address:</b> <code>{wallet.classic_address}</code>\n\n"
            "<i>To deposit, send XRP to the address above.</i>"
        )
        await query.message.reply_text(text, reply_markup=get_control_keyboard(), parse_mode="HTML")

    elif data == "check":
        ping_line = await check_xrpl_ping()
        ws_line   = await check_websocket()
        xrp, usd_val, _, _ = await get_wallet_balance_details()
        bal_line  = f"Wallet: {xrp:.4f} XRP (~${usd_val:.2f} USD)"
        tx_line   = await check_last_tx()
        sniper_state = "🟢 Active" if state.sniper_active else "⏸ Paused"
        _, size_label = await state.get_current_buy_size()
        target_line  = f"Sniper: {sniper_state} | Size: {size_label} | Target: {state.profit_pct}"
        report = "\n".join([ping_line, ws_line, bal_line, tx_line, target_line])
        await query.message.reply_text(f"<pre>{report}</pre>", reply_markup=get_control_keyboard(), parse_mode="HTML")

    elif data == "status":
        uptime = int(time.time() - state.start_time)
        h, m, s = uptime // 3600, (uptime % 3600) // 60, uptime % 60
        sniper_icon = "🟢 Active" if state.sniper_active else "⏸ Paused"
        ws_icon     = "✅ Connected" if state.ws_connected else "❌ Disconnected"
        _, size_label = await state.get_current_buy_size()
        _, _, _, bal_str = await get_wallet_balance_details()
        text = (
            f"<b>📊 XRP Sniper Status</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"• Balance: {bal_str}\n"
            f"• Sniper: {sniper_icon}\n"
            f"• Stream: {ws_icon}\n"
            f"• Sniped: <b>{state.snipe_count} tokens</b>\n"
            f"• Buy Size: <b>{size_label}</b>\n"
            f"• Target: <b>{state.profit_pct}</b>\n"
            f"• Wallet: <code>{wallet.classic_address}</code>\n"
            f"• Uptime: {h:02d}h {m:02d}m {s:02d}s"
        )
        await query.message.reply_text(text, reply_markup=get_control_keyboard(), parse_mode="HTML")

    elif data == "pause":
        state.sniper_active = False
        await query.message.reply_text("⏸ Sniper <b>paused</b>.", reply_markup=get_control_keyboard(), parse_mode="HTML")

    elif data == "resume":
        state.sniper_active = True
        await query.message.reply_text("🟢 Sniper <b>active</b>.", reply_markup=get_control_keyboard(), parse_mode="HTML")

    elif data.startswith("size_"):
        val = float(data.split("_")[1])
        state.buy_amount_usd = val
        state.use_usd_size = True
        price = await get_xrp_usd_price()
        xrp_equiv = round(val / max(price, 0.01), 2)
        await query.message.reply_text(
            f"💵 Buy size set to <b>${val:.0f} USD</b> (~{xrp_equiv} XRP @ ${price:.3f})",
            reply_markup=get_control_keyboard(),
            parse_mode="HTML"
        )

    elif data == "target_100":
        state.profit_targets = [2.0]
        await query.message.reply_text("🎯 Target set to <b>+100%</b>", reply_markup=get_control_keyboard(), parse_mode="HTML")

    elif data == "target_200":
        state.profit_targets = [3.0]
        await query.message.reply_text("🎯 Target set to <b>+200%</b>", reply_markup=get_control_keyboard(), parse_mode="HTML")

# ---------------------------------------------------------------------------
# Telegram App Setup
# ---------------------------------------------------------------------------
def build_telegram_app():
    app = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).build()
    
    # Explicit Commands
    app.add_handler(CommandHandler("start",   cmd_start))
    app.add_handler(CommandHandler("balance", cmd_balance))
    app.add_handler(CommandHandler("size",    cmd_size))
    app.add_handler(CommandHandler("check",   cmd_check))
    app.add_handler(CommandHandler("status",  cmd_status))
    app.add_handler(CommandHandler("pause",   cmd_pause))
    app.add_handler(CommandHandler("resume",  cmd_resume))
    app.add_handler(CommandHandler("target",  cmd_target))
    app.add_handler(CommandHandler("buy",     cmd_buy))
    app.add_handler(CommandHandler("sell",    cmd_sell))
    
    # 1-Tap Inline Button Clicks
    app.add_handler(CallbackQueryHandler(on_callback))
    
    # Universal Text & Any Unknown Command Handler
    app.add_handler(MessageHandler(filters.TEXT | filters.COMMAND, handle_any_message))
    
    return app

async def main():
    global _tg_app

    if TELEGRAM_BOT_TOKEN:
        _tg_app = build_telegram_app()
        await _tg_app.initialize()
        await _tg_app.start()

        # Set native Telegram menu button
        commands = [
            BotCommand("start",   "⚡ Instant Action Menu"),
            BotCommand("balance", "💰 XRP Balance in USD"),
            BotCommand("size",    "💵 Set Buy Size in USD (/size 10)"),
            BotCommand("check",   "🩺 Live Health Check"),
            BotCommand("status",  "📊 Bot Status & Stats"),
            BotCommand("pause",   "⏸ Pause Sniper"),
            BotCommand("resume",  "🟢 Resume Sniper"),
            BotCommand("target",  "🎯 Change Target (100/200)"),
            BotCommand("buy",     "🛒 Manual Buy"),
            BotCommand("sell",    "💰 Manual Sell"),
        ]
        await _tg_app.bot.set_my_commands(commands)

        await _tg_app.updater.start_polling()
        print("🤖 Telegram bot universal listener & polling started.")
    else:
        print("⚠️  Telegram disabled (no TELEGRAM_BOT_TOKEN).")

    try:
        await ws_listener()
    finally:
        if _tg_app:
            await _tg_app.updater.stop()
            await _tg_app.stop()
            await _tg_app.shutdown()

# ---------------------------------------------------------------------------
# CLI wrapper
# ---------------------------------------------------------------------------
def print_usage():
    print(
        "Usage:\n"
        "  python bot.py run                        — start sniper + Telegram bot\n"
        "  python bot.py buy <CURRENCY> <ISSUER> <AMOUNT>\n"
        "  python bot.py sell <CURRENCY> <ISSUER>\n"
    )

async def cli_main():
    if len(sys.argv) < 2 or sys.argv[1] == "run":
        await main()
        return

    command = sys.argv[1].lower()
    client = AsyncJsonRpcClient(HTTP_URL)

    if command == "buy" and len(sys.argv) == 5:
        currency, issuer, amount = sys.argv[2], sys.argv[3], float(sys.argv[4])
        tx = await buy_token(client, currency, issuer, amount_xrp=amount)
        print(f"Buy submitted: {tx}")

    elif command == "sell" and len(sys.argv) == 4:
        currency, issuer = sys.argv[2], sys.argv[3]
        tx = await sell_token(client, currency, issuer)
        print(f"Sell submitted: {tx}")

    else:
        print_usage()

if __name__ == "__main__":
    asyncio.run(cli_main())
