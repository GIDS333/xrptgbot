#!/usr/bin/env python3
"""XRPL Token Sniper Bot

This bot monitors the XRPL WebSocket stream for new AMM pools (token launches).
When a new token is detected it can automatically buy a configurable amount of XRP
and later sell when a profit target is reached. It also sends notifications to
Telegram/Discord (placeholder) and provides a simple CLI for manual trades.

⚠️ HIGH RISK DISCLAIMER: Trading on decentralized exchanges involves
significant risk of loss. Use this software at your own risk. The author
provides no guarantee of profitability.
"""

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Dict, Any

from dotenv import load_dotenv
from xrpl.asyncio.clients import AsyncWebsocketClient, AsyncJsonRpcClient
from xrpl.models.transactions import OfferCreate
from xrpl.asyncio.transaction import safe_sign_and_submit_transaction
from xrpl.wallet import Wallet

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
CONFIG_PATH = Path(__file__).parent / "config.json"
SEEN_TOKENS_PATH = Path(__file__).parent / "seen_tokens.json"

load_dotenv()  # loads .env from project root

# Required env vars
SEED = os.getenv("XRPL_SEED")
if not SEED:
    print("XRPL_SEED not set in .env file. Exiting.")
    sys.exit(1)
# Optional Telegram notifications
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
# Initialize Bot if credentials are provided
if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
    from telegram import Bot
    tg_bot = Bot(token=TELEGRAM_BOT_TOKEN)
else:
    tg_bot = None

async def send_telegram(message: str):
    """Send a message via Telegram if bot is configured."""
    if tg_bot:
        try:
            await tg_bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=message, parse_mode="HTML")
        except Exception as e:
            print(f"⚠️ Failed to send Telegram message: {e}")

# Load wallet (testnet/mainnet detected from config)
with open(CONFIG_PATH) as f:
    CONFIG = json.load(f)

NETWORK_URL = CONFIG["network_url"]
BUY_AMOUNT_XRP = float(CONFIG.get("buy_amount_xrp", 10))
PROFIT_TARGETS = CONFIG.get("profit_targets", [2.0])  # multiplier e.g., 2.0 = 100% profit

wallet = Wallet(seed=SEED, sequence=0)  # sequence will be refreshed automatically

# ---------------------------------------------------------------------------
# Helper persistence utilities
# ---------------------------------------------------------------------------
def load_seen_tokens() -> set:
    if SEEN_TOKENS_PATH.exists():
        return set(json.load(SEEN_TOKENS_PATH))
    return set()

def save_seen_tokens(tokens: set):
    with open(SEEN_TOKENS_PATH, "w") as f:
        json.dump(list(tokens), f, indent=2)

# ---------------------------------------------------------------------------
# Core logic
# ---------------------------------------------------------------------------
async def buy_token(client: AsyncJsonRpcClient, currency: str, issuer: str) -> str:
    """Create an ImmediateOrCancel OfferCreate to buy the token with XRP.

    Returns the transaction hash.
    """
    # Convert XRP amount to drops (1 XRP = 1_000_000 drops)
    xrp_drops = int(BUY_AMOUNT_XRP * 1_000_000)
    offer = OfferCreate(
        account=wallet.classic_address,
        taker_gets={"currency": "XRP", "value": str(BUY_AMOUNT_XRP)},
        taker_pays={"currency": currency, "issuer": issuer, "value": "0"},
        flags=OfferCreate.Flags.IMMEDIATE_OR_CANCEL,
    )
    # Sign & submit
    response = await safe_sign_and_submit_transaction(offer, wallet, client)
    return response.result.get("tx_json", {}).get("hash", "")

async def get_price(client: AsyncJsonRpcClient, currency: str, issuer: str) -> float:
    """Retrieve the current price of the token in XRP using the AMM pool.

    This is a simplified placeholder – real implementation should query the
    AMMInfo command or order book and compute the price.
    """
    # Placeholder: return a dummy price; replace with actual logic.
    return BUY_AMOUNT_XRP  # pretend 1:1 for now

async def sell_token(client: AsyncJsonRpcClient, currency: str, issuer: str) -> str:
    """Create an OfferCreate to sell the token back to XRP.
    """
    # Determine how much of the token we hold – placeholder assumes we bought exact amount.
    # In a real bot you would query the account's trust line balance.
    token_amount = "0"  # TODO: fetch actual balance
    offer = OfferCreate(
        account=wallet.classic_address,
        taker_gets={"currency": currency, "issuer": issuer, "value": token_amount},
        taker_pays={"currency": "XRP", "value": "0"},
        flags=OfferCreate.Flags.IMMEDIATE_OR_CANCEL,
    )
    response = await safe_sign_and_submit_transaction(offer, wallet, client)
    return response.result.get("tx_json", {}).get("hash", "")

async def monitor_and_sell(client: AsyncJsonRpcClient, currency: str, issuer: str):
    """Watch the token price and sell when a profit target is reached."""
    entry_price = await get_price(client, currency, issuer)
    target_prices = [entry_price * mult for mult in PROFIT_TARGETS]
    print(f"Entry price for {currency}/{issuer[:6]}..: {entry_price} XRP")
    while True:
        await asyncio.sleep(5)  # poll interval
        current_price = await get_price(client, currency, issuer)
        for target in target_prices:
            if current_price >= target:
                print(f"Target reached! Selling {currency} at {current_price} XRP")
                tx_hash = await sell_token(client, currency, issuer)
                print(f"Sell transaction submitted: {tx_hash}")
                return

async def handle_new_token(tx: Dict[str, Any], client_ws, client_rpc, seen: set):
    """Process a transaction that may signal a new token launch."""
    # Identify the token – for AMMCreate the currency and issuer are in the transaction.
    if tx.get("TransactionType") == "AMMCreate":
        currency = tx["Asset"].get("Currency")
        issuer = tx["Asset"].get("Issuer")
    elif tx.get("TransactionType") == "TrustSet":
        # TrustSet may be part of token creation but we ignore for simplicity.
        return
    else:
        return

    token_id = f"{currency}:{issuer}"
    if token_id in seen:
        return
    seen.add(token_id)
    save_seen_tokens(seen)
    print(f"New token detected: {currency} issued by {issuer}")
    # Send Telegram notification (if configured)
    message = f"<b>New token launched!</b>\n<b>Name/Code:</b> {currency}\n<b>Issuer:</b> {issuer}\n<b>Link:</b> https://xrpdex.fun/{currency}/{issuer}" 
    await send_telegram(message)

    # Auto‑buy logic (configurable – here always buy)
    await asyncio.sleep(1)  # brief stabilization delay
    tx_hash = await buy_token(client_rpc, currency, issuer)
    print(f"Bought {currency} – tx hash: {tx_hash}")
    # Start price monitoring for profit taking
    asyncio.create_task(monitor_and_sell(client_rpc, currency, issuer))

async def ws_listener():
    seen = load_seen_tokens()
    async with AsyncWebsocketClient(NETWORK_URL) as client_ws, AsyncJsonRpcClient(NETWORK_URL) as client_rpc:
        await client_ws.subscribe(["transactions"])
        print("Subscribed to transactions stream…")
        async for message in client_ws:
            if message.get("type") != "transaction" or "transaction" not in message:
                continue
            tx = message["transaction"]
            if tx.get("TransactionType") in {"AMMCreate", "TrustSet"}:
                asyncio.create_task(handle_new_token(tx, client_ws, client_rpc, seen))

# ---------------------------------------------------------------------------
# Simple CLI for manual trades
# ---------------------------------------------------------------------------
def print_usage():
    print("Usage:\n  python bot.py buy <CURRENCY> <ISSUER> <XRP_AMOUNT>\n  python bot.py sell <CURRENCY> <ISSUER>\n  python bot.py run   # start the sniper")

async def cli_main():
    if len(sys.argv) < 2:
        print_usage()
        return
    command = sys.argv[1].lower()
    if command == "run":
        await ws_listener()
    elif command == "buy" and len(sys.argv) == 5:
        currency, issuer, amount = sys.argv[2], sys.argv[3], float(sys.argv[4])
        global BUY_AMOUNT_XRP
        BUY_AMOUNT_XRP = amount
        async with AsyncJsonRpcClient(NETWORK_URL) as client_rpc:
            tx_hash = await buy_token(client_rpc, currency, issuer)
            print(f"Buy order submitted: {tx_hash}")
    elif command == "sell" and len(sys.argv) == 4:
        currency, issuer = sys.argv[2], sys.argv[3]
        async with AsyncJsonRpcClient(NETWORK_URL) as client_rpc:
            tx_hash = await sell_token(client_rpc, currency, issuer)
            print(f"Sell order submitted: {tx_hash}")
    else:
        print_usage()

if __name__ == "__main__":
    asyncio.run(cli_main())
