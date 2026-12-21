# AtmosBot — Telegram weather bot

[Русский](README.md) · **English**

A bot on `python-telegram-bot` v22: current weather, detailed forecast, 5-day
forecast and a daily digest (morning/noon/evening, Moscow time).

## Features

- `/start` — menu: top-5 Russian cities or your own city.
- Current weather for the selected city (`weather` API, city level, not district).
- `🔍 Detailed forecast` — humidity, wind with gusts, pressure (mm Hg),
  cloud cover, visibility, sunrise/sunset in local time.
- `📅 5-day forecast` — 3-hour points grouped by day, the entry closest to 12:00
  as the "characteristic" one, plus the daily min/max.
- `🔔 Digest subscription` — pick a preset time or type your own as HH:MM (Moscow
  time); APScheduler jobs go through `job-queue` and are restored from SQLite on start.
- `🔕 Disable digest` — removes the jobs and the flag in the database.

## Layout

```
main.py               the whole bot: config, SQLite, OWM, formatting, handlers, jobs
requirements.txt      python-telegram-bot[job-queue], python-dotenv, aiohttp
Dockerfile            python:3.12-slim
docker-compose.yml    weather_bot container, volume ./data:/app/data
.env                  BOT_TOKEN, OWM_API_KEY, DATA_DIR
data/                 SQLite (weather.db), created automatically
legacy/               previous aiogram implementation (unused)
```

## Run

```bash
docker compose build
docker compose up -d
docker logs weather_bot --tail 30
```

Locally without Docker:

```bash
python -m venv .venv && .venv/Scripts/activate   # Linux: source .venv/bin/activate
pip install -r requirements.txt
DATA_DIR=./data python main.py
```

## Database schema

```sql
CREATE TABLE users (
    chat_id    INTEGER PRIMARY KEY,
    city       TEXT,
    notify     TEXT DEFAULT '',   -- digest time "HH:MM" (Moscow)
    subscribed INTEGER DEFAULT 0
);
```

## Keys

- `BOT_TOKEN` — from @BotFather.
- `OWM_API_KEY` — https://home.openweathermap.org/api_keys (a new key can take up
  to 2 hours to activate).

`.env` never goes into git or the Docker image.
