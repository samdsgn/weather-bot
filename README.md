# AtmosBot — Telegram-бот погоды

**Русский** · [English](README.en.md)

Бот на `python-telegram-bot` v22: текущая погода, подробный прогноз, прогноз на
5 дней и ежедневная рассылка (утро/день/вечер МСК).

## Возможности

- `/start` — меню: топ-5 городов России или свой город.
- Текущая погода выбранного города (`weather` API, город, а не район).
- `🔍 Подробный прогноз` — влажность, ветер с порывами, давление (мм рт. ст.),
  облачность, видимость, восход/закат по местному времени.
- `📅 Прогноз на 5 дней` — группировка 3-часовых точек по дням, «характерная»
  запись ближайшая к 12:00 + минимум/максимум суток.
- `🔔 Подписка на рассылку` — выбор из готовых времён или своё время в формате ЧЧ:ММ (МСК); задания APScheduler
  через `job-queue`, восстанавливаются из SQLite при старте.
- `🔕 Отключить рассылку` — снимает задания и флаг в БД.

## Структура

```
main.py               весь бот: конфиг, SQLite, OWM, форматирование, хендлеры, джобы
requirements.txt      python-telegram-bot[job-queue], python-dotenv, aiohttp
Dockerfile            python:3.12-slim
docker-compose.yml    контейнер weather_bot, volume ./data:/app/data
.env                  BOT_TOKEN, OWM_API_KEY, DATA_DIR
data/                 SQLite (weather.db), создаётся автоматически
legacy/               прежняя реализация на aiogram (не используется)
```

## Запуск

```bash
docker compose build
docker compose up -d
docker logs weather_bot --tail 30
```

Локально без Docker:

```bash
python -m venv .venv && .venv/Scripts/activate   # Linux: source .venv/bin/activate
pip install -r requirements.txt
DATA_DIR=./data python main.py
```

## Схема БД

```sql
CREATE TABLE users (
    chat_id    INTEGER PRIMARY KEY,
    city       TEXT,
    notify     TEXT DEFAULT '',   -- время рассылки "ЧЧ:ММ" (МСК)
    subscribed INTEGER DEFAULT 0
);
```

## Ключи

- `BOT_TOKEN` — у @BotFather.
- `OWM_API_KEY` — https://home.openweathermap.org/api_keys (новый ключ может
  активироваться до 2 часов).

`.env` в git и в docker-образ не попадает.
