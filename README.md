# Amazon Monitoring Telegram Bot

Monitors products on Amazon.com.tr, stores price history in SQLite, and sends Telegram alerts when prices drop, rise, or new products appear.

Built in 2021 as a freelance automation project. The monitoring loop and the bot run side by side: a scraper thread polls product pages through a proxy service, and a Telegram bot (admin-only) receives the alerts and controls the monitor.

## What it does

- Polls watched Amazon.com.tr product pages on an interval (default 5 minutes) via the ScraperAPI proxy
- Saves every check to a local SQLite database and compares against the previous state
- Sends Telegram alerts for price drops, price increases, and newly listed products
- Supports several notification bots in parallel, plus an admin bot with commands:
  - `/discount`, `/raise`, `/new` - turn each alert type on or off (persisted in `data/settings.json`)
  - `/log` - push the latest log
  - `/api` - show ScraperAPI account usage and remaining requests
  - `/help` - command list

## Tech stack

- Python 3, asyncio and threading (scraper loop and bot run concurrently)
- requests-html and aiohttp for fetching and parsing product pages
- python-telegram-bot (v13 Updater API) for alerts and admin commands
- ScraperAPI client for proxy rotation
- SQLite3 for local price history

## Requirements

- Python 3.8+
- A ScraperAPI account and API key
- One or more Telegram bot tokens from BotFather, and your Telegram chat ID (admin)

## Setup

1. Install dependencies:

   ```
   pip install -r requirements.txt
   ```

2. Open `Scraper_Bot.py` and fill in the placeholders at the top of the file and in the `AmazonScraper` class:
   - `API_KEY` - your ScraperAPI key
   - The bot tokens (`<telegram bot token>`, `<token 1>` ... `<token 4>`)
   - `ADMIN_LIST` and the group chat ID with your own chat IDs

   Never commit real tokens or keys to a public repository.

3. Run it:

   ```
   python Scraper_Bot.py
   ```

## Usage

Once running, the scraper polls in the background and alerts arrive in Telegram. Use the admin bot commands above to toggle alert types and check API quota. Settings persist in `data/settings.json`, and price history accumulates in the SQLite database under `data/`.

## Tests

No automated tests. Behaviour was verified live against the store and the bots.

## Notes

Amazon page markup changes over time, so the selectors may need refreshing before a new run. This repository is a reference build from 2021, kept as-is.
