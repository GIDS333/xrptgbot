# XRPL Token Sniper Bot

## ⚠️ HIGH-RISK DISCLAIMER
This software is provided **as-is** for educational purposes only. Trading on the XRP Ledger DEX carries a **high risk of loss**. The author makes **no warranties** regarding profitability, safety, or correctness of the code. Use it at **your own risk** and only with funds you can afford to lose.

---

## Overview
Watches the XRPL WebSocket stream for **new AMM pool creations** (a reliable signal that a new token is launching). When one appears it:
1. Sends a Telegram notification.
2. Auto-buys a configurable amount of XRP (if sniper is active).
3. Monitors price and auto-sells when a profit target (+100% or +200%) is hit.
4. Provides a full **Telegram control panel** to manage everything while the bot runs.

---

## Telegram Commands

| Command | Description |
|---------|-------------|
| `/status` | Shows sniper state, WebSocket status, # sniped, profit target, uptime |
| `/pause` | Pauses auto-sniping (notifications and manual trades still work) |
| `/resume` | Resumes auto-sniping |
| `/target 100` | Sets auto-sell target to +100% profit |
| `/target 200` | Sets auto-sell target to +200% profit |
| `/buy TOKEN ISSUER AMOUNT` | Manual buy — spends AMOUNT XRP for the token |
| `/sell TOKEN ISSUER` | Manual sell — dumps your full bag of that token |
| `/check` | **Real health check** — ping, WebSocket, wallet balance, last tx validation |

### /check example output
```
XRPL Ping: OK (45ms)
WebSocket: Connected
Wallet Balance: 150.5000 XRP
Last Tx: Validated (hash: ABC123DEF456...)
Sniper: Active | Target: 100%
```
If any check fails it will say FAILED with a reason.

---

## Quick Start

```bash
# 1. Clone the repo
git clone https://github.com/GIDS333/xrptgbot.git
cd xrptgbot

# 2. Create virtual environment
python3 -m venv venv && source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Configure
cp .env.example .env
# Edit .env — add XRPL_SEED, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID

# 5. Run
python bot.py run
```

## CLI (without full bot)
```bash
python bot.py buy <CURRENCY> <ISSUER> <XRP_AMOUNT>
python bot.py sell <CURRENCY> <ISSUER>
```

---

## Configuration (`config.json`)

| Key | Description | Default |
|-----|-------------|---------|
| `network_url` | XRPL node WebSocket URL | `wss://s1.ripple.com:51234` |
| `buy_amount_xrp` | XRP to spend per auto-buy | `10` |
| `profit_targets` | List of multipliers: `2.0` = 100%, `3.0` = 200% | `[2.0, 3.0]` |

---

## Project Structure
```
.
├── bot.py            — main bot (sniper + Telegram control panel)
├── config.json       — runtime settings
├── requirements.txt  — Python dependencies
├── .env.example      — template for secrets
└── seen_tokens.json  — runtime: prevents duplicate buys
```

## Safety Tips
- Keep your seed in `.env` only — never commit it.
- Test on **XRPL Testnet** first (change `network_url`).
- Start with a tiny `buy_amount_xrp` (e.g. `0.1`).
- Use `/check` to verify the bot is healthy before leaving it unattended.
