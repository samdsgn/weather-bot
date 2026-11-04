"""AtmosBot — Telegram-бот погоды.

Стек: python-telegram-bot v22 (job-queue), aiohttp, SQLite.
Данные: OpenWeatherMap (current + 5 day / 3 hour forecast).
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import sqlite3
import time as _stdlib_time
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from typing import Iterator

import aiohttp
from dotenv import load_dotenv
from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    Defaults,
    MessageHandler,
    filters,
    AIORateLimiter,
)

load_dotenv()

# ---------------------------------------------------------------------------
# Константы
# ---------------------------------------------------------------------------

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OWM_KEY = os.getenv("OWM_API_KEY", "")
DATA_DIR = os.getenv("DATA_DIR", "data")
DB_PATH = os.path.join(DATA_DIR, "weather.db")

MSK = timezone(timedelta(hours=3))

TOP_CITIES = [
    "Москва",
    "Санкт-Петербург",
    "Новосибирск",
    "Екатеринбург",
    "Казань",
]

NOTIFY_TIMES = {
    "🌅 Утро (08:00)": "08:00",
    "☀️ День (13:00)": "13:00",
    "🌙 Вечер (19:00)": "19:00",
}

OWM_BASE = "https://api.openweathermap.org/data/2.5"
HTTP_TIMEOUT = aiohttp.ClientTimeout(total=15)

logging.basicConfig(
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("weather_bot")
_LAST_CITY_TS: dict[int, float] = {}

_session: aiohttp.ClientSession | None = None


# ---------------------------------------------------------------------------
# SQLite
# ---------------------------------------------------------------------------


@contextmanager
def db() -> Iterator[sqlite3.Connection]:
    """Соединение с БД: коммит при успехе, откат при ошибке, всегда close()."""
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def db_init() -> None:
    with db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                chat_id     INTEGER PRIMARY KEY,
                city        TEXT,
                notify      TEXT DEFAULT '',
                subscribed  INTEGER DEFAULT 0
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_users_subscribed ON users (subscribed)"
        )
    logger.info("БД готова: %s", DB_PATH)


def get_user(chat_id: int) -> dict:
    with db() as conn:
        row = conn.execute(
            "SELECT chat_id, city, notify, subscribed FROM users WHERE chat_id = ?",
            (chat_id,),
        ).fetchone()
    if row is None:
        return {"chat_id": chat_id, "city": None, "notify": "", "subscribed": 0}
    return dict(row)


def set_user(
    chat_id: int,
    city: str | None = None,
    notify: str | None = None,
    subscribed: int | None = None,
) -> None:
    current = get_user(chat_id)
    new_city = current["city"] if city is None else city
    new_notify = current["notify"] if notify is None else notify
    new_subscribed = current["subscribed"] if subscribed is None else subscribed
    with db() as conn:
        conn.execute(
            """
            INSERT INTO users (chat_id, city, notify, subscribed)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(chat_id) DO UPDATE SET
                city = excluded.city,
                notify = excluded.notify,
                subscribed = excluded.subscribed
            """,
            (chat_id, new_city, new_notify, new_subscribed),
        )


def subscribed_users() -> list[dict]:
    with db() as conn:
        rows = conn.execute(
            """
            SELECT chat_id, city, notify FROM users
            WHERE subscribed = 1 AND city IS NOT NULL AND notify != ''
            """
        ).fetchall()
    return [dict(row) for row in rows]


# ---------------------------------------------------------------------------
# OpenWeatherMap
# ---------------------------------------------------------------------------


class WeatherError(Exception):
    """Погоду получить не удалось (сеть, ключ, лимит, формат)."""


class CityNotFound(WeatherError):
    """Город не найден в OpenWeatherMap."""


async def get_session() -> aiohttp.ClientSession:
    global _session
    if _session is None or _session.closed:
        # force_close: не переиспользуем keep-alive соединения — прокси и NAT
        # на пути к OWM иногда молча их роняют, и запрос висит до таймаута.
        connector = aiohttp.TCPConnector(force_close=True, enable_cleanup_closed=True)
        _session = aiohttp.ClientSession(
            timeout=HTTP_TIMEOUT, connector=connector
        )
    return _session


async def close_session() -> None:
    global _session
    if _session is not None and not _session.closed:
        await _session.close()
    _session = None


async def owm_request(endpoint: str, city: str, retries: int = 2, **params) -> dict:
    query = {
        "q": city,
        "appid": OWM_KEY,
        "units": "metric",
        "lang": "ru",
        **params,
    }
    url = f"{OWM_BASE}/{endpoint}"
    last_error: Exception | None = None

    for attempt in range(1, retries + 1):
        session = await get_session()
        try:
            async with session.get(url, params=query) as resp:
                if resp.status == 200:
                    return await resp.json()
                if resp.status == 404:
                    raise CityNotFound(city)
                if resp.status == 401:
                    raise WeatherError("OpenWeatherMap отклонил API-ключ (401)")
                if resp.status == 429:
                    raise WeatherError("превышен лимит запросов OpenWeatherMap (429)")
                body = (await resp.text())[:200]
                raise WeatherError(f"HTTP {resp.status}: {body}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_error = exc
            logger.warning(
                "OWM %s: попытка %d/%d не удалась (%s)",
                endpoint,
                attempt,
                retries,
                type(exc).__name__,
            )
            if attempt < retries:
                await asyncio.sleep(0.4)

    raise WeatherError(
        f"сеть недоступна: {type(last_error).__name__ if last_error else 'unknown'}"
    ) from last_error


async def owm_current(city: str) -> dict:
    data = await owm_request("weather", city)
    if not data.get("name"):
        data["name"] = city
    return data


async def owm_forecast(city: str) -> dict:
    data = await owm_request("forecast", city)
    # в /forecast название города лежит во вложенном объекте city
    if not data.get("name"):
        data["name"] = (data.get("city") or {}).get("name") or city
    return data


# ---------------------------------------------------------------------------
# Форматирование
# ---------------------------------------------------------------------------


def weather_emoji(code: int | None) -> str:
    if code is None:
        return "🌈"
    if 200 <= code <= 299:
        return "⛈"
    if 300 <= code <= 399:
        return "🌦"
    if 500 <= code <= 599:
        return "🌧"
    if 600 <= code <= 699:
        return "❄️"
    if 700 <= code <= 799:
        return "🌫"
    if code == 800:
        return "☀️"
    if 801 <= code <= 804:
        return "☁️"
    return "🌈"


def _temp(value: float | None) -> str:
    return f"{round(float(value or 0)):+d}°C"


def _local(ts: int, offset: int) -> datetime:
    """Время события в часовом поясе города (offset — секунды от UTC)."""
    return datetime.fromtimestamp(ts + offset, tz=timezone.utc)


def _pressure_mmhg(hpa: float | None) -> int:
    return round(float(hpa or 0) * 0.750062)


def fmt_current(data: dict, detailed: bool = False) -> str:
    main = data.get("main") or {}
    wind = data.get("wind") or {}
    clouds = data.get("clouds") or {}
    sys = data.get("sys") or {}
    weather = (data.get("weather") or [{}])[0]
    offset = int(data.get("timezone") or 0)
    city = html.escape(data.get("name") or "—")
    description = html.escape((weather.get("description") or "").capitalize())

    lines = [
        f"{weather_emoji(weather.get('id'))} <b>{city}</b>",
        "",
        f"🌡 <b>{_temp(main.get('temp'))}</b> · {description}",
        f"🤔 Ощущается как {_temp(main.get('feels_like'))}",
    ]

    if detailed:
        gust = wind.get("gust")
        wind_text = f"{float(wind.get('speed') or 0):.1f} м/с"
        if gust:
            wind_text += f" (порывы до {float(gust):.1f} м/с)"
        visibility = data.get("visibility")
        lines += [
            "",
            f"💧 Влажность: {main.get('humidity', 0)}%",
            f"💨 Ветер: {wind_text}",
            f"☁️ Облачность: {clouds.get('all', 0)}%",
            f"📊 Давление: {_pressure_mmhg(main.get('pressure'))} мм рт. ст.",
        ]
        if visibility:
            lines.append(f"👁 Видимость: {visibility / 1000:.1f} км")
        if sys.get("sunrise") and sys.get("sunset"):
            sunrise = _local(int(sys["sunrise"]), offset).strftime("%H:%M")
            sunset = _local(int(sys["sunset"]), offset).strftime("%H:%M")
            lines.append(f"🌅 Восход: {sunrise} · Закат: {sunset}")

    return "\n".join(lines)


def _forecast_buckets(data: dict) -> list[tuple[date, list[tuple[datetime, dict]]]]:
    offset = int(data.get("timezone") or 0)
    buckets: dict[date, list[tuple[datetime, dict]]] = {}
    for item in data.get("list") or []:
        if "dt" not in item:
            continue
        local = _local(int(item["dt"]), offset)
        buckets.setdefault(local.date(), []).append((local, item))
    return sorted(buckets.items())


def fmt_forecast(data: dict, days: int = 5, title: str = "Прогноз на 5 дней") -> str:
    city = html.escape(data.get("name") or "—")
    buckets = _forecast_buckets(data)
    lines = [f"📅 <b>{title}: {city}</b>", ""]

    if not buckets:
        lines.append("Данных прогноза нет.")
        return "\n".join(lines)

    for day, entries in buckets[:days]:
        # ближайшая к 12:00 запись — «характерная» погода дня
        target = min(
            entries,
            key=lambda pair: abs((pair[0].hour * 60 + pair[0].minute) - 12 * 60),
        )
        target_item = target[1]
        weather = (target_item.get("weather") or [{}])[0]
        temps = [
            float((item.get("main") or {}).get("temp") or 0) for _, item in entries
        ]
        description = html.escape((weather.get("description") or "").capitalize())
        lines.append(
            f"{day.strftime('%d.%m')} · {weather_emoji(weather.get('id'))} "
            f"<b>{_temp(target_item.get('main', {}).get('temp'))}</b> "
            f"({_temp(min(temps))} … {_temp(max(temps))}) · {description}"
        )

    return "\n".join(lines)


def fmt_forecast_today(data: dict) -> str:
    return fmt_forecast(data, days=1, title="Прогноз на сегодня")


# ---------------------------------------------------------------------------
# Клавиатуры
# ---------------------------------------------------------------------------


def kb_cities() -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(city, callback_data=f"city:{city}")] for city in TOP_CITIES]
    rows.append([InlineKeyboardButton("✏️ Ввести свой город", callback_data="city:custom")])
    return InlineKeyboardMarkup(rows)


def kb_main(has_city: bool = True) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton("🔍 Подробный прогноз", callback_data="detailed"),
            InlineKeyboardButton("📅 Прогноз на 5 дней", callback_data="forecast"),
        ],
        [InlineKeyboardButton("🔔 Подписка на рассылку", callback_data="subscribe")],
    ]
    rows.append(
        [InlineKeyboardButton("🏙 Сменить город", callback_data="city:choose")]
    )
    if not has_city:
        rows.pop(0)
    return InlineKeyboardMarkup(rows)


def kb_times() -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(label, callback_data=f"ntime:{value}")]
        for label, value in NOTIFY_TIMES.items()
    ]
    rows.append([InlineKeyboardButton("⏰ Своё время (ЧЧ:ММ)", callback_data="ntime:custom")])
    rows.append([InlineKeyboardButton("🔕 Отключить рассылку", callback_data="unsubscribe")])
    rows.append([InlineKeyboardButton("✅ Готово", callback_data="ndone")])
    return InlineKeyboardMarkup(rows)


GREETING = (
    "🌤 <b>Привет! Я AtmosBot</b>\n\n"
    "Показываю текущую погоду и прогноз по данным OpenWeatherMap.\n"
    "Для начала выбери город — из списка или свой:"
)

TEXT_HINT = (
    "Выбери действие на клавиатуре или отправь /start.\n\n"
    "Команды: /start — меню, /weather — погода, /help — помощь"
)


# ---------------------------------------------------------------------------
# Планировщик подписок
# ---------------------------------------------------------------------------


def _job_name(chat_id: int, hhmm: str) -> str:
    return f"daily:{chat_id}:{hhmm}"


def remove_jobs(application: Application, chat_id: int) -> None:
    job_queue = application.job_queue
    if job_queue is None:
        return
    for job in job_queue.jobs():
        if job.name and job.name.startswith(f"daily:{chat_id}:"):
            job.schedule_removal()


def schedule_job(application: Application, chat_id: int, hhmm: str, city: str) -> None:
    job_queue = application.job_queue
    if job_queue is None:
        logger.error("JobQueue недоступен — подписка не создана")
        return

    hour, minute = (int(part) for part in hhmm.split(":"))
    run_time = time(hour=hour, minute=minute, tzinfo=MSK)
    name = _job_name(chat_id, hhmm)

    for existing in job_queue.get_jobs_by_name(name):
        existing.schedule_removal()

    job_queue.run_daily(
        send_daily,
        time=run_time,
        name=name,
        chat_id=chat_id,
        data={"city": city},
    )
    logger.info("Подписка: chat_id=%s город=%s время=%s МСК", chat_id, city, hhmm)


async def send_daily(context: ContextTypes.DEFAULT_TYPE) -> None:
    job = context.job
    if job is None:
        return
    chat_id = job.chat_id
    user = get_user(chat_id)
    city = (job.data or {}).get("city") or user["city"]
    if not city:
        logger.warning("Подписка без города: chat_id=%s", chat_id)
        return

    try:
        current = await owm_current(city)
        forecast = await owm_forecast(city)
        text = (
            f"🔔 <b>Погода на сегодня</b>\n\n"
            f"{fmt_current(current)}\n\n"
            f"{fmt_forecast_today(forecast)}"
        )
        await context.bot.send_message(
            chat_id=chat_id,
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=kb_main(),
        )
        logger.info("Рассылка отправлена: chat_id=%s (%s)", chat_id, city)
    except CityNotFound:
        logger.warning("Город не найден при рассылке: chat_id=%s (%s)", chat_id, city)
    except WeatherError as exc:
        logger.error("Ошибка рассылки chat_id=%s: %s", chat_id, exc)
    except Exception:
        logger.exception("Не удалось отправить рассылку chat_id=%s", chat_id)


# ---------------------------------------------------------------------------
# Хендлеры
# ---------------------------------------------------------------------------


async def show_weather(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    city: str,
    detailed: bool = False,
) -> None:
    """Показать погоду: редактирует сообщение с кнопки или отвечает на текст."""
    try:
        data = await owm_current(city)
    except CityNotFound:
        await _reply(update, f"❌ Город «{html.escape(city)}» не найден. Попробуй другой.")
        return
    except WeatherError as exc:
        logger.error("Ошибка OWM для %s: %s", city, exc)
        await _reply(update, "⚠️ Сервис погоды недоступен. Попробуй позже.")
        return

    await _reply(update, fmt_current(data, detailed=detailed), kb_main())


async def _reply(
    update: Update,
    text: str,
    keyboard: InlineKeyboardMarkup | None = None,
) -> None:
    """Ответить текстом сообщения или отредактировать сообщение с кнопки."""
    query = update.callback_query
    if query is not None:
        try:
            await query.edit_message_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard
            )
            return
        except Exception:
            logger.warning("edit_message_text не удался, отправляю новое сообщение")
            if query.message is not None:
                await query.message.reply_text(
                    text, parse_mode=ParseMode.HTML, reply_markup=keyboard
                )
                return
    if update.effective_message is not None:
        await update.effective_message.reply_text(
            text, parse_mode=ParseMode.HTML, reply_markup=keyboard
        )


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = update.effective_chat.id
    context.user_data.clear()  # type: ignore[union-attr]
    user = get_user(chat_id)

    text = GREETING
    if user["city"]:
        text = (
            f"🌤 <b>AtmosBot</b>\n\n"
            f"Твой город: <b>{html.escape(user['city'])}</b>\n"
            f"Выбери действие или смени город:"
        )
        await update.effective_message.reply_text(
            text,
            parse_mode=ParseMode.HTML,
            reply_markup=kb_main(has_city=True),
        )
        return

    await update.effective_message.reply_text(
        text, parse_mode=ParseMode.HTML, reply_markup=kb_cities()
    )


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.effective_message.reply_text(
        "📖 <b>Что я умею</b>\n\n"
        "/start — меню и выбор города\n"
        "/weather [город] — текущая погода\n"
        "/help — эта справка\n\n"
        "Кнопки под сообщением: подробный прогноз, прогноз на 5 дней, "
        "подписка на ежедневную рассылку (08:00, 13:00 или 19:00 МСК).",
        parse_mode=ParseMode.HTML,
    )


async def cmd_weather(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = update.effective_chat.id
    args = context.args or []
    city = " ".join(args).strip() if args else None
    if not city:
        city = get_user(chat_id)["city"]
    if not city:
        await update.effective_message.reply_text(
            "Сначала выбери город:", reply_markup=kb_cities()
        )
        return
    await show_weather(update, context, chat_id, city)


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat_id = update.effective_chat.id
    message = update.effective_message
    if message is None or not message.text:
        return

    now = _stdlib_time.monotonic()
    last = _LAST_CITY_TS.get(chat_id, 0.0)
    if now - last < 3.0:
        await message.reply_text("⏳ Подожди пару секунд перед следующим запросом.")
        return
    _LAST_CITY_TS[chat_id] = now

    if (context.user_data or {}).get("awaiting_time"):
        text = message.text.strip()
        try:
            hour, minute = (int(p) for p in text.split(":"))
            assert 0 <= hour <= 23 and 0 <= minute <= 59
            hhmm = f"{hour:02d}:{minute:02d}"
        except (ValueError, AssertionError):
            await message.reply_text("Формат неверный. Введи время как ЧЧ:ММ, например 07:30.")
            return
        user = get_user(chat_id)
        city = user.get("city")
        if not city:
            await message.reply_text("Сначала выбери город через /start.")
            context.user_data.pop("awaiting_time", None)  # type: ignore[union-attr]
            return
        set_user(chat_id, notify=hhmm, subscribed=1)
        schedule_job(context.application, chat_id, hhmm, city)
        context.user_data.pop("awaiting_time", None)  # type: ignore[union-attr]
        await message.reply_text(
            f"✅ Готово! Каждый день в <b>{hhmm}</b> МСК пришлю погоду для города "
            f"<b>{html.escape(city)}</b>.",
            parse_mode=ParseMode.HTML,
            reply_markup=kb_main(),
        )
        return

    if not (context.user_data or {}).get("awaiting_city"):
        await message.reply_text(
            TEXT_HINT, parse_mode=ParseMode.HTML, reply_markup=kb_main()
        )
        return

    city = message.text.strip()
    if len(city) < 2 or len(city) > 60:
        await message.reply_text("Название выглядит странно. Попробуй ещё раз.")
        return

    try:
        data = await owm_current(city)
    except CityNotFound:
        await message.reply_text(
            f"❌ Город «{html.escape(city)}» не найден. Введи другой или /start.",
            parse_mode=ParseMode.HTML,
        )
        return
    except WeatherError as exc:
        logger.error("Ошибка OWM при вводе города: %s", exc)
        await message.reply_text("⚠️ Сервис погоды недоступен. Попробуй позже.")
        return

    context.user_data.pop("awaiting_city", None)  # type: ignore[union-attr]
    set_user(chat_id, city=city)
    await message.reply_text(
        f"✅ Город сохранён: <b>{html.escape(city)}</b>\n\n{fmt_current(data)}",
        parse_mode=ParseMode.HTML,
        reply_markup=kb_main(),
    )


async def cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if query is None or query.message is None:
        return
    await query.answer()

    data = query.data or ""
    chat_id = query.message.chat_id
    user = get_user(chat_id)

    # --- выбор города ---
    if data == "city:custom":
        context.user_data["awaiting_city"] = True  # type: ignore[index]
        await query.edit_message_text(
            "✏️ Напиши название города (например, <b>Владивосток</b>):",
            parse_mode=ParseMode.HTML,
        )
        return

    if data == "city:choose":
        await query.edit_message_text(
            "🏙 Выбери город из списка или введи свой:",
            parse_mode=ParseMode.HTML,
            reply_markup=kb_cities(),
        )
        return

    if data.startswith("city:"):
        city = data.split(":", 1)[1]
        try:
            await owm_current(city)
        except CityNotFound:
            await query.edit_message_text(
                "❌ Город не найден. Попробуй другой.",
                parse_mode=ParseMode.HTML,
                reply_markup=kb_cities(),
            )
            return
        except WeatherError as exc:
            logger.error("Ошибка OWM для %s: %s", city, exc)
            await query.edit_message_text(
                "⚠️ Сервис погоды недоступен. Попробуй позже.",
                parse_mode=ParseMode.HTML,
            )
            return

        set_user(chat_id, city=city)
        context.user_data.pop("awaiting_city", None)  # type: ignore[union-attr]
        await show_weather(update, context, chat_id, city)
        return

    # --- погода и прогноз ---
    if data in {"detailed", "forecast"}:
        city = user["city"]
        if not city:
            await query.edit_message_text(
                "Сначала выбери город:", reply_markup=kb_cities()
            )
            return
        if data == "detailed":
            await show_weather(update, context, chat_id, city, detailed=True)
            return

        try:
            forecast = await owm_forecast(city)
        except CityNotFound:
            await query.edit_message_text("❌ Город не найден. Выбери другой:", reply_markup=kb_cities())
            return
        except WeatherError as exc:
            logger.error("Ошибка OWM (forecast) для %s: %s", city, exc)
            await query.edit_message_text("⚠️ Сервис погоды недоступен. Попробуй позже.")
            return
        await _reply(update, fmt_forecast(forecast), kb_main())
        return

    # --- подписка ---
    if data == "subscribe":
        if not user["city"]:
            await query.edit_message_text(
                "Сначала выбери город:", reply_markup=kb_cities()
            )
            return
        status = (
            f"✅ Сейчас включено: <b>{user['notify']}</b> МСК"
            if user["subscribed"] and user["notify"]
            else "Сейчас рассылка выключена."
        )
        await query.edit_message_text(
            f"🔔 <b>Ежедневная рассылка</b>\n{status}\n\n"
            f"Выбери время (МСК):",
            parse_mode=ParseMode.HTML,
            reply_markup=kb_times(),
        )
        return

    if data == "ntime:custom":
        await query.edit_message_text(
            "⏰ Введи время рассылки в формате <b>ЧЧ:ММ</b> (МСК), например 07:30:",
            parse_mode=ParseMode.HTML,
        )
        context.user_data["awaiting_time"] = True  # type: ignore[index]
        return

    if data.startswith("ntime:"):
        hhmm = data.split(":", 1)[1]
        city = user["city"]
        if not city:
            await query.edit_message_text(
                "Сначала выбери город:", reply_markup=kb_cities()
            )
            return
        set_user(chat_id, notify=hhmm, subscribed=1)
        schedule_job(context.application, chat_id, hhmm, city)
        await query.edit_message_text(
            f"✅ Готово! Каждый день в <b>{hhmm}</b> МСК пришлю погоду для города "
            f"<b>{html.escape(city)}</b>.",
            parse_mode=ParseMode.HTML,
            reply_markup=kb_main(),
        )
        return

    if data == "unsubscribe":
        remove_jobs(context.application, chat_id)
        set_user(chat_id, subscribed=0)
        await query.edit_message_text(
            "🔕 Рассылка отключена. Включить снова — кнопка «Подписка на рассылку».",
            reply_markup=kb_main(),
        )
        return

    if data == "ndone":
        await query.edit_message_text(
            "Готово. Что дальше?", reply_markup=kb_main()
        )
        return

    logger.warning("Неизвестный callback: %s", data)
    await query.edit_message_text("Не понял кнопку. Отправь /start.")


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("Ошибка при обработке апдейта", exc_info=context.error)


# ---------------------------------------------------------------------------
# Запуск
# ---------------------------------------------------------------------------


async def post_init(application: Application) -> None:
    db_init()
    restored = 0
    for row in subscribed_users():
        schedule_job(application, row["chat_id"], row["notify"], row["city"])
        restored += 1
    logger.info("Восстановлено подписок из БД: %d", restored)

    try:
        await application.bot.set_my_commands(
            [
                BotCommand("start", "Меню и выбор города"),
                BotCommand("weather", "Текущая погода"),
                BotCommand("help", "Помощь"),
            ]
        )
    except Exception:
        logger.warning("Не удалось обновить список команд", exc_info=True)


async def post_shutdown(application: Application) -> None:
    await close_session()


def main() -> None:
    missing = [
        name
        for name, value in (("BOT_TOKEN", BOT_TOKEN), ("OWM_API_KEY", OWM_KEY))
        if not value
    ]
    if missing:
        raise SystemExit(
            f"Не заданы переменные окружения: {', '.join(missing)}. "
            "Заполни .env (см. .env.example)."
        )

    db_init()

    defaults = Defaults(parse_mode=ParseMode.HTML, tzinfo=MSK)
    application = (
        Application.builder()
        .token(BOT_TOKEN)
        .defaults(defaults)
        .rate_limiter(AIORateLimiter(overall_max_rate=30, overall_time_period=1, group_max_rate=1, group_time_period=2))
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    application.add_handler(CommandHandler(["start", "menu"], cmd_start))
    application.add_handler(CommandHandler("help", cmd_help))
    application.add_handler(CommandHandler("weather", cmd_weather))
    application.add_handler(CallbackQueryHandler(cb))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    application.add_error_handler(on_error)

    logger.info("Бот запускается (python-telegram-bot, polling)")
    application.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    main()
