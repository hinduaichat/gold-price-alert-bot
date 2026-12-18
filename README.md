# XauAltBot

Telegram bot for gold and silver price alerts. Runs entirely on GitHub
Actions (free for public repositories) — no server, no database; alert
state is a JSON file committed back to this repo.

[@XauAltBot](https://t.me/XauAltBot) · prices from [gold-api.com](https://gold-api.com)

## Commands

| command | example | what it does |
| --- | --- | --- |
| `/price` | | live gold & silver prices |
| `/alert` | `/alert above 2700` | ping when gold crosses a level |
| | `/alert silver below 45` | same for silver |
| | `/alert above 2700 near 30` | heads-up 30 pips before the level (default 50) |
| | `/alert up 1%` | ping on a 1% rise from now |
| | `/alert down 0.5%` | ping on a 0.5% drop |
| `/alerts` | | list alerts, with live distance to each level |
| `/delete <id>` | `/delete 3` | remove an alert |

Level alerts send a heads-up when price comes within 50 pips of the level
($5.00 gold, $0.50 silver) — before it's crossed. Percentage alerts track
the move from the moment they're set. All alerts are one-shot: they remove
themselves after firing.

## How it stays up

`bot.py` polls Telegram and checks prices every 20 s for 50 minutes, then
commits its state and exits; the workflow immediately starts the next run.
`watchdog.yml` checks every 15 minutes that a run is alive and restarts the
chain if it died. A concurrency group keeps a single bot instance polling
Telegram at any time.

State (alerts + the Telegram update offset) lives in `state/state.json` and
is pushed after every change, so the next run resumes exactly where the
last one stopped.

## Setup

`TELEGRAM_BOT_TOKEN` (from [@BotFather](https://t.me/BotFather)) is the
only secret, stored under Settings → Secrets and variables → Actions.

## Local run

```sh
TELEGRAM_BOT_TOKEN="123456:ABC..." python bot.py     # runs 50 minutes
TELEGRAM_BOT_TOKEN="123456:ABC..." RUN_MINUTES=1 python bot.py
```

## Notes

- Prices in USD per troy ounce, refreshed roughly once a minute; indicative
  only, not financial advice.
- GitHub disables scheduled workflows after 60 days of repository
  inactivity; the bot's own state commits count as activity.
