# XRPL Token Sniper Bot

## ⚠️ HIGH‑RISK DISCLAIMER
This software is provided **as‑is** for educational purposes only. Trading on the XRP Ledger DEX (or any decentralized exchange) carries a **high risk of loss**. The author makes **no warranties** regarding profitability, safety, or correctness of the code. Use it at **your own risk** and only with funds you can afford to lose.

---

## Overview
The bot watches the XRPL WebSocket transaction stream for **new AMM pool creations** – a reliable signal that a new token is being launched. When a launch is detected it:
1. Sends a notification (Telegram/Discord placeholder).
2. Optionally executes an Immediate‑Or‑Cancel market buy for a configurable amount of XRP.
3. Monitors the token price via the AMM pool and automatically sells when a profit target (e.g., +100 % or +200 %) is reached.
4. Provides a tiny CLI for manual `buy`/`sell` commands.

## Quick Start
```bash
# 1. Clone / copy the project into your workspace
# 2. Create a Python virtual environment (recommended)
python3 -m venv venv
source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Create a .env file (see .env.example) with your XRPL seed.
#    NEVER commit this file to a repo!

# 5. Run the sniper (will subscribe to the stream)
python bot.py run
```

### Manual trades
```bash
# Buy a token (overrides the default buy amount for this call)
python bot.py buy <CURRENCY> <ISSUER> <XRP_AMOUNT>

# Sell the token you hold
python bot.py sell <CURRENCY> <ISSUER>
```

## Configuration (`config.json`)
| Key | Description | Default |
|-----|-------------|---------|
| `network_url` | XRPL node WebSocket URL. | `wss://xrplcluster.com` |
| `buy_amount_xrp` | Amount of XRP to spend on each auto‑buy (can be overridden via CLI). | `10` |
| `profit_targets` | List of **multipliers** for taking profit. `2.0` = 100 % gain, `3.0` = 200 % gain. | `[2.0, 3.0]` |

## Notification Hook
The function `handle_new_token` contains a comment `# TODO: send Telegram/Discord notification here.`
Replace that section with your favourite notification library – e.g. `python‑telegram‑bot` or a Discord webhook – and format the message:
```
New token launched!
Name/Code: {currency}
Issuer: {issuer}
Link: https://xrpdex.fun/{currency}/{issuer}
```

## Persistence
Seen tokens are stored in `seen_tokens.json`. The bot will not attempt to buy the same token twice across restarts.

## Safety Tips
* Keep your **seed** in a `.env` file; never hard‑code it.
* Test on **XRPL Testnet** before using Mainnet.
* Start with a very small `buy_amount_xrp` and increase only after you’re confident.
* Monitor the bot’s logs; it prints transaction hashes and price updates.

---

## Project Structure
```
.
├─ bot.py            # main async bot implementation
├─ config.json       # runtime configuration
├─ requirements.txt  # Python dependencies
├─ .env.example      # example env file (seed placeholder)
└─ seen_tokens.json  # generated at runtime
```
