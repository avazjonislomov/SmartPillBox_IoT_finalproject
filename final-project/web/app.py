from __future__ import annotations

import hashlib
import html
import json
import os
import queue
import random
import re
import secrets
import sqlite3
import sys
import threading
import time
import urllib.request
import uuid
from contextlib import contextmanager
from datetime import date as Date, datetime, timedelta, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
from flask import Flask, Response, jsonify, render_template_string, request

# ================================ НАСТРОЙКИ =================================
MQTT_HOST, MQTT_PORT = "turin.iotserver.uz", 2890
MQTT_USER, MQTT_PASS = "userTTPU", "mqttpass"
BASE = "ttpu/islomov/pillbox"
T_CMD, T_SCHEDULE, T_CONFIG = f"{BASE}/cmd", f"{BASE}/schedule", f"{BASE}/config"
T_STATE, T_EVENT, T_STATUS = f"{BASE}/state", f"{BASE}/event", f"{BASE}/status"

TZ = timezone(timedelta(hours=5))                      # Ташкент, UTC+5, без летнего времени
DB = Path(__file__).with_name("pillbox.db")
VOICE_DIR = Path(__file__).with_name("voice_cache")   # готовые mp3, чтобы не синтезировать заново
PASSWORD = os.environ.get("PILLBOX_PASSWORD", "")      # пусто = без входа (демо на своём ПК)
COMMANDS = {"test", "demo", "find", "sync", "taken", "snooze", "skip"}
FAMILY_MAX = 10
DEFAULTS = {"schedule": "08:00,14:00,21:00", "remind": "10", "timeout": "30",
            "notify_due": "1", "notify_missed": "1", "sound": "1", "voice": "1",
            "tg_token": "", "tg_chat": "", "tg_name": "", "tg_bot": "",
            "family_code": "", "last_report": ""}


def now() -> datetime:
    return datetime.now(TZ)


# ================================ БАЗА ДАННЫХ ===============================
@contextmanager
def db():
    """Короткое соединение на каждый вызов: commit при успехе, rollback при ошибке, close всегда.
    У каждого потока (Flask, MQTT, Telegram, сторож) своё соединение -> потокобезопасно."""
    con = sqlite3.connect(DB, timeout=5)
    con.row_factory = sqlite3.Row
    try:
        with con:
            yield con
    finally:
        con.close()


# Таблицы: события приёма, настройки (ключ-значение) и семья (родственники в Telegram).
with db() as con:
    con.executescript("""
    CREATE TABLE IF NOT EXISTS events(
        id INTEGER PRIMARY KEY, date TEXT, pill TEXT, event TEXT, time TEXT,
        delay INTEGER, src TEXT, via TEXT DEFAULT '', UNIQUE(date, pill, event, time));
    CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
    CREATE TABLE IF NOT EXISTS family(chat TEXT PRIMARY KEY, name TEXT, added TEXT);
    """)
    con.executemany("INSERT OR IGNORE INTO settings VALUES(?, ?)", DEFAULTS.items())
    # код приглашения для QR создаётся один раз (случайный, его нельзя угадать)
    con.execute("UPDATE settings SET value=? WHERE key='family_code' AND value=''", (secrets.token_hex(4),))


def get_settings() -> dict:
    with db() as con:
        return {r["key"]: r["value"] for r in con.execute("SELECT * FROM settings")}


def save_settings(**kv):
    with db() as con:
        con.executemany("INSERT OR REPLACE INTO settings VALUES(?, ?)", [(k, str(v)) for k, v in kv.items()])


def normalize_schedule(text: str) -> str:
    """ '8:00, 14:30,8:00 ,25:00' -> '08:00,14:30' (только правильные, без повторов, по порядку) """
    times = set()
    for part in text.replace(";", ",").split(","):
        try:
            h, m = (int(x) for x in part.strip().split(":"))
        except ValueError:
            continue
        if 0 <= h < 24 and 0 <= m < 60:
            times.add(f"{h:02d}:{m:02d}")
    return ",".join(sorted(times)[:8])


# ================================ СОБЫТИЯ ===================================
RESULTS = ("taken", "missed", "skipped")
NOT_REAL = "('remote','demo')"     # тест и живое демо не считаются плановыми таблетками


def add_event(ev: dict) -> bool:
    """Сохраняет событие. False = такое событие уже было (MQTT QoS 1 может прислать дважды)."""
    try:
        with db() as con:
            if ev["event"] in RESULTS and ev.get("src") != "offline":
                # аптечка работала без интернета и теперь прислала настоящий итог ->
                # он заменяет догадку сервера «пропущено (офлайн)» для этой же таблетки
                con.execute("DELETE FROM events WHERE date=? AND pill=? AND src='offline'", (ev["date"], ev["pill"]))
            if ev["event"] == "taken":
                # «Принял» после «Пропущено» -> принял поздно, а не пропустил
                con.execute("DELETE FROM events WHERE date=? AND pill=? AND event='missed'", (ev["date"], ev["pill"]))
            con.execute("INSERT INTO events(date,pill,event,time,delay,src,via) VALUES(?,?,?,?,?,?,?)",
                        (ev["date"], ev["pill"], ev["event"], ev["time"], ev.get("delay", -1), ev.get("src", ""),
                         ev.get("via", "")))
        return True
    except sqlite3.IntegrityError:
        return False


def was_missed(date: str, pill: str) -> bool:
    with db() as con:
        return con.execute("SELECT 1 FROM events WHERE date=? AND pill=? AND event='missed' LIMIT 1",
                           (date, pill)).fetchone() is not None


def pill_has_result(date: str, pill: str) -> bool:
    with db() as con:
        return con.execute(f"SELECT 1 FROM events WHERE date=? AND pill=? AND src NOT IN {NOT_REAL} LIMIT 1",
                           (date, pill)).fetchone() is not None


# Всё, что приходит по MQTT, — недоверенные данные: брокер общий для всей группы, пароль
# публичный. В базу, на сайт и в Telegram попадают только правильно оформленные события.
RE_PILL, RE_DATE, RE_TIME = re.compile(r"\d\d:\d\d|test"), re.compile(r"\d{4}-\d\d-\d\d"), re.compile(r"\d\d:\d\d:\d\d")


def clean_event(ev) -> dict | None:
    if not isinstance(ev, dict) or ev.get("event") not in ("due", "reminder", *RESULTS):
        return None
    pill, date, tm = str(ev.get("pill", "")), str(ev.get("date", "")), str(ev.get("time", ""))
    if not RE_PILL.fullmatch(pill) or (date and not RE_DATE.fullmatch(date)) or (tm and not RE_TIME.fullmatch(tm)):
        return None
    try:
        delay = int(ev.get("delay", -1))
    except (TypeError, ValueError):
        delay = -1
    src = ev.get("src") if ev.get("src") in ("schedule", "remote", "demo") else "schedule"
    via = ev.get("via") if ev.get("via") in ("box", "button", "remote") else ""
    return {"event": ev["event"], "pill": pill, "date": date, "time": tm, "delay": delay, "src": src, "via": via}


# ================================ СТАТИСТИКА ================================
def history(limit=40) -> list:
    with db() as con:
        rows = con.execute("SELECT * FROM events WHERE event NOT IN ('due','reminder') "
                           "ORDER BY date DESC, time DESC, id DESC LIMIT ?", (limit,)).fetchall()
    return [dict(r) for r in rows]


def adherence(days=7) -> dict:
    """Соблюдение за 7 дней: сколько принято / пропущено / пропущено намеренно + средняя реакция."""
    since = (now() - timedelta(days=days - 1)).strftime("%Y-%m-%d")
    with db() as con:
        rows = con.execute("SELECT date, event, COUNT(*) n FROM events WHERE date>=? AND src!='demo' "
                           "AND event IN('taken','missed','skipped') GROUP BY date, event", (since,)).fetchall()
        avg = con.execute("SELECT AVG(delay) FROM events WHERE date>=? AND src!='demo' AND event='taken'",
                          (since,)).fetchone()[0]
    zero = lambda: {"taken": 0, "missed": 0, "skipped": 0}
    per_day = {(now() - timedelta(days=i)).strftime("%Y-%m-%d"): zero() for i in range(days)}
    for r in rows:
        per_day.setdefault(r["date"], zero())[r["event"]] = r["n"]
    taken = sum(v["taken"] for v in per_day.values())
    missed = sum(v["missed"] for v in per_day.values())
    skipped = sum(v["skipped"] for v in per_day.values())
    total = taken + missed + skipped
    return {"days": [{"date": k, **v} for k, v in sorted(per_day.items())],
            "taken": taken, "missed": missed, "skipped": skipped,
            "percent": round(100 * taken / total) if total else None,
            "avg_delay": round(avg) if avg is not None else None}


def grade(score: int | None) -> str:
    if score is None:
        return "—"
    return "A" if score >= 90 else "B" if score >= 75 else "C" if score >= 60 else "D"


def pulse(weeks=4) -> dict:
    """«Пульс приёма».
    Серия: сколько дней подряд без пропусков (в дне есть «принял» и нет «пропущено»).
    Сегодня ещё не закончилось: пока нет пропуска, оно серию не обрывает.
    Недельная оценка = 80 % соблюдение + 20 % пунктуальность (принял в первые 5 минут)."""
    with db() as con:
        rows = con.execute("SELECT date, event, delay FROM events WHERE src!='demo' "
                           "AND event IN ('taken','missed','skipped')").fetchall()
    days: dict[str, dict] = {}
    for r in rows:
        d = days.setdefault(r["date"], {"taken": 0, "missed": 0, "skipped": 0, "on_time": 0})
        d[r["event"]] += 1
        if r["event"] == "taken" and 0 <= r["delay"] <= 300:
            d["on_time"] += 1
    good = lambda d: d is not None and d["taken"] > 0 and d["missed"] == 0
    today = now().date()

    # текущая серия: идём назад от сегодня (или от вчера, если сегодня пока пусто)
    t = days.get(today.isoformat())
    day = today if good(t) else today - timedelta(days=1)
    streak = 0
    if not (t and t["missed"]):
        while good(days.get(day.isoformat())):
            streak += 1
            day -= timedelta(days=1)

    # лучшая серия за всю историю
    best = run = 0
    prev = None
    for key in sorted(days):
        d = Date.fromisoformat(key)
        run = run + 1 if good(days[key]) and prev == d - timedelta(days=1) else (1 if good(days[key]) else 0)
        best, prev = max(best, run), d

    # последние 7 дней — точки, как в Duolingo
    last7 = []
    for i in range(6, -1, -1):
        d = today - timedelta(days=i)
        v = days.get(d.isoformat())
        status = "good" if good(v) else "bad" if v and v["missed"] else "none"
        last7.append({"date": d.isoformat(), "day": "MTWTFSS"[d.weekday()], "status": status})

    # оценка за каждую из последних недель (понедельник - воскресенье)
    monday = today - timedelta(days=today.weekday())
    week_list = []
    for w in range(weeks - 1, -1, -1):
        start = monday - timedelta(weeks=w)
        tot = taken = on_time = 0
        for i in range(7):
            v = days.get((start + timedelta(days=i)).isoformat())
            if v:
                tot += v["taken"] + v["missed"] + v["skipped"]
                taken += v["taken"]
                on_time += v["on_time"]
        score = round(100 * (0.8 * taken / tot + 0.2 * (on_time / taken if taken else 0))) if tot else None
        week_list.append({"week": start.strftime("%d.%m"), "score": score, "grade": grade(score),
                          "adherence": round(100 * taken / tot) if tot else None})
    return {"streak": streak, "best": max(best, streak), "last7": last7, "weeks": week_list}


def today_plan(schedule: str) -> list:
    """Каждая таблетка сегодня и её итог: принял / пропустил / пропустил намеренно / звенит / впереди."""
    date = now().strftime("%Y-%m-%d")
    with db() as con:
        rows = con.execute(f"SELECT pill, event, delay FROM events WHERE date=? AND src NOT IN {NOT_REAL} ORDER BY id",
                           (date,)).fetchall()
    result = {}
    for r in rows:
        result[r["pill"]] = {"status": {"due": "ringing", "reminder": "ringing"}.get(r["event"], r["event"]),
                             "delay": r["delay"]}
    hm = now().strftime("%H:%M")
    return [{"pill": d, **result.get(d, {"status": "upcoming" if d > hm else "no data", "delay": -1})}
            for d in schedule.split(",") if d]


# ================================ СЕМЬЯ =====================================
def family_list() -> list:
    with db() as con:
        return [dict(r) for r in con.execute("SELECT chat, name, added FROM family ORDER BY added")]


def invite_link(s: dict | None = None) -> str:
    """Ссылка-приглашение t.me/<бот>?start=fam_<код>: её и кодирует QR на сайте."""
    s = s or get_settings()
    return f"https://t.me/{s['tg_bot']}?start=fam_{s['family_code']}" if s["tg_bot"] else ""


def qr_svg(text: str) -> str:
    """QR-код как SVG (библиотека qrcode). Нет библиотеки -> пустая строка, сайт покажет ссылку."""
    try:
        import qrcode
        import qrcode.image.svg
    except ImportError:
        return ""
    img = qrcode.make(text, image_factory=qrcode.image.svg.SvgPathImage, box_size=12, border=2)
    return img.to_string(encoding="unicode")


# ================================ ЖИВОЕ СОСТОЯНИЕ ===========================
state = {"broker": False, "device": "unknown", "box": {}}
lock = threading.Lock()
clients: set[queue.Queue] = set()           # одна очередь на каждую открытую вкладку (под lock)


def snapshot(notify: dict | None = None) -> dict:
    all_s = get_settings()
    with lock:
        snap = {"broker": state["broker"], "device": state["device"], "box": dict(state["box"])}
    s = {k: v for k, v in all_s.items() if k != "tg_token"}  # токен бота на страницу не отправляется
    s["tg_ready"] = bool(all_s["tg_token"])
    snap.update(settings=s, history=history(), stats=adherence(), pulse=pulse(),
                today=today_plan(s["schedule"]), family=family_list(), invite=invite_link(all_s),
                server_time=now().strftime("%H:%M:%S"), notify=notify)
    return snap


def broadcast(notify: dict | None = None) -> None:
    data = json.dumps(snapshot(notify))
    with lock:
        targets = list(clients)
    for q in targets:
        try:
            q.put_nowait(data)
        except queue.Full:                  # вкладка не читает (закрыта / спит) -> убрать
            with lock:
                clients.discard(q)


# ================================ ГОЛОС =====================================
def spoken(pill: str) -> str:
    """'08:00' -> '8 o'clock', '14:30' -> '14:30': так синтезатор читает время естественно."""
    if not re.fullmatch(r"\d\d:\d\d", pill):
        return "test"
    h, m = int(pill[:2]), int(pill[3:])
    return f"{h} o'clock" if m == 0 else f"{h}:{m:02d}"


def voice_file(text: str) -> Path | None:
    """Синтез речи gTTS -> mp3 в voice_cache/. Одинаковые фразы берутся из кэша.
    Нет библиотеки или интернета -> None: тогда бот просто пришлёт текст без голоса."""
    path = VOICE_DIR / (hashlib.sha1(text.encode()).hexdigest()[:16] + ".mp3")
    if path.exists():
        return path
    try:
        from gtts import gTTS
        VOICE_DIR.mkdir(exist_ok=True)
        gTTS(text, lang="en").save(str(path))
        return path
    except Exception as e:                  # noqa: BLE001 — голос необязателен, бот работает и без него
        print("voice synthesis failed:", e)
        path.unlink(missing_ok=True)
        return None


# ================================ TELEGRAM-БОТ ==============================
# 1) @BotFather -> /newbot -> скопировать токен -> вставить на сайте
# 2) открыть бота и нажать Start -> этот чат становится владельцем и получает напоминания
# 3) родственник сканирует QR на сайте -> Start -> получает тревоги о пропуске
def tg_api(method: str, http_timeout=10, **params):
    token = get_settings()["tg_token"].strip()
    if not token:
        return None
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/{method}", method="POST",
                                 data=json.dumps(params).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=http_timeout) as r:
        return json.loads(r.read())


def tg_upload(method: str, fields: dict, file_field: str, path: Path, mime: str):
    """Отправка файла (голосового) в Telegram: multipart/form-data, собранный вручную через urllib."""
    token = get_settings()["tg_token"].strip()
    if not token:
        return None
    boundary = uuid.uuid4().hex
    body = b"".join(f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
                    for k, v in fields.items())
    body += (f'--{boundary}\r\nContent-Disposition: form-data; name="{file_field}"; filename="{path.name}"\r\n'
             f"Content-Type: {mime}\r\n\r\n").encode() + path.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/{method}", data=body, method="POST",
                                 headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read())


OWNER_KEYBOARD = {"keyboard": [["/status", "/today", "/pulse"], ["/test", "/demo", "/find"], ["/history", "/family"]],
                  "resize_keyboard": True}
FAMILY_KEYBOARD = {"keyboard": [["/status", "/today", "/pulse"], ["/stop"]], "resize_keyboard": True}
OWNER_HELP = "Commands: /status /today /pulse /history /test /demo /find /family"
FAMILY_HELP = "Commands: /status /today /pulse · /stop = leave the family"


def tg_send(text: str, chat: str | None = None, inline: list | None = None, voice: str = "",
            keyboard: dict | None = None):
    """Сообщение в отдельном потоке (сайт и MQTT не ждут Telegram). voice = фраза для голосового."""
    chat = chat or get_settings()["tg_chat"]
    if not chat:
        return
    params = {"chat_id": chat, "text": text, "parse_mode": "HTML", "reply_markup": keyboard or OWNER_KEYBOARD}
    if inline:                                    # кнопки прямо под напоминанием
        params["reply_markup"] = {"inline_keyboard": inline}

    def send():
        try:
            tg_api("sendMessage", **params)
            if voice and get_settings()["voice"] == "1" and (path := voice_file(voice)):
                tg_upload("sendVoice", {"chat_id": chat}, "voice", path, "audio/mpeg")
        except OSError as e:
            print("telegram send failed:", e)
    threading.Thread(target=send, daemon=True).start()


def tg_family(text: str, voice: str = ""):
    """То же сообщение всем родственникам."""
    for member in family_list():
        tg_send(text, member["chat"], voice=voice, keyboard=FAMILY_KEYBOARD)


def owner_name() -> str:
    return get_settings()["tg_name"] or "Your relative"


ALERT_BUTTONS = [[{"text": "✅ Taken", "callback_data": "taken"},
                  {"text": "⏰ Remind in 10 min", "callback_data": "snooze"},
                  {"text": "❌ Skip", "callback_data": "skip"}]]
LATE_BUTTONS = [[{"text": "✅ I took it now", "callback_data": "taken"}]]


def notify(kind: str, ev: dict):
    """Кто что получает:
       владелец — «пора» (с голосом), напоминание, «пропущено», «принято» + серия, «офлайн»;
       семья    — «пропущено» (с голосом) и «всё хорошо, принял поздно».
    Возвращает уведомление для сайта (всплывашка в браузере)."""
    s = get_settings()
    pill, demo = ev.get("pill", ""), ev.get("src") == "demo"
    tag = " (live demo)" if demo else ""
    name = html.escape(owner_name())
    if kind == "due":
        title, text = "Time to take your pill" + tag, f"Pill {pill}: the red light is on. Take the pill and press Taken."
        if s["notify_due"] == "1":
            tg_send(f"💊 <b>{title}</b>\n{html.escape(text)}", inline=ALERT_BUTTONS,
                    voice=f"Time to take your {spoken(pill)} pill. Press Taken when you are done.")
    elif kind == "reminder":
        title, text = "You haven't taken your pill yet" + tag, f"Pill {pill} is still waiting. The red light is on."
        if s["notify_due"] == "1":
            tg_send(f"⏰ <b>{title}</b>\n{html.escape(text)}", inline=ALERT_BUTTONS,
                    voice=f"Reminder. Your {spoken(pill)} pill is still waiting.")
    elif kind == "missed":
        title, text = "Pill missed" + tag, f"You did not take your {pill} pill on time ({ev['date']})."
        if s["notify_missed"] == "1":
            tg_send(f"⚠️ <b>{title}</b>\n{html.escape(text)}",
                    inline=LATE_BUTTONS if ev.get("src") != "offline" else None)
        tg_family(f"🚨 <b>{name} missed a pill{tag}</b>\nThe {pill} pill was not taken. Please give them a call.",
                  voice=f"Attention. {owner_name()} missed the {spoken(pill)} pill. Please give them a call.")
    elif kind == "taken":
        p = pulse()
        title = "Pill taken" + tag
        text = f"Pill {pill} taken." + ("" if demo else f" Streak: {p['streak']} days.")
        streak = "" if demo else f"\n🔥 Streak: <b>{p['streak']}</b> days in a row (best {p['best']})"
        tg_send(f"✅ <b>{title}</b> · {pill}{streak}")
        if ev.get("late"):
            tg_family(f"✅ All good: {name} took the {pill} pill (late){tag}.")
    elif kind == "offline":
        title, text = "Pill box is offline", "The box lost its internet connection."
        tg_send(f"📴 <b>{title}</b>\n{text}")
    else:
        return None
    return {"title": title, "text": text, "kind": kind}


def tg_status_text() -> str:
    with lock:
        online, box = state["device"] == "online", dict(state["box"])
    if not online:
        return "📴 The box is <b>offline</b>."
    e = lambda k: html.escape(str(box.get(k) or "—"))      # данные аптечки пришли по MQTT -> экранируем
    mode = {"idle": "✅ All good, waiting", "alert": f"🔔 TIME TO TAKE PILL {e('pill')}",
            "missed": f"⚠️ Pill missed: {e('pill')}"}.get(box.get("mode"), "—")
    st, p = adherence(), pulse()
    pct = f"{st['percent']}%" if st["percent"] is not None else "—"
    sched = html.escape(str(box.get("schedule") or get_settings()["schedule"]))
    return (f"{mode}\nNext pill: <b>{e('next')}</b>\nSchedule: {sched}\n"
            f"Adherence (7 days): <b>{pct}</b> · 🔥 streak <b>{p['streak']}</b> days")


def tg_pulse_text() -> str:
    p = pulse()
    dots = "".join({"good": "🟢", "bad": "🔴", "none": "⚪"}[d["status"]] for d in p["last7"])
    weeks = "\n".join(f"  {w['week']}: <b>{w['grade']}</b>" + (f" ({w['score']})" if w["score"] is not None else "")
                      for w in p["weeks"])
    return (f"🔥 <b>Pill pulse</b>\nStreak: <b>{p['streak']}</b> days without a miss (best {p['best']})\n"
            f"Last 7 days: {dots}\nWeekly score (adherence 80% + on time 20%):\n{weeks}")


def tg_today_text() -> str:
    icons = {"taken": "✅", "missed": "❌", "skipped": "⏭", "ringing": "🔔", "upcoming": "⏳", "no data": "·"}
    rows = [f"{icons.get(d['status'], '·')} {d['pill']}  {d['status']}" for d in today_plan(get_settings()["schedule"])]
    return "<b>Today</b>\n" + ("\n".join(rows) or "No schedule")


def tg_join_family(chat: str, name: str, code: str):
    """Родственник отсканировал QR: /start fam_<код>. Код сверяется, чат добавляется в семью."""
    s = get_settings()
    if not s["tg_chat"]:
        tg_send("The box owner has not connected this bot yet.", chat, keyboard={"remove_keyboard": True})
    elif chat == s["tg_chat"]:
        tg_send("You are the owner of this box. Family members join by scanning the QR code on the website.", chat)
    elif not secrets.compare_digest(code, s["family_code"]):
        tg_send("⛔ This invite code is old or wrong. Ask for the new QR code.", chat, keyboard={"remove_keyboard": True})
    elif len(family_list()) >= FAMILY_MAX and not any(m["chat"] == chat for m in family_list()):
        tg_send("⛔ The family list is full.", chat, keyboard={"remove_keyboard": True})
    else:
        with db() as con:
            con.execute("INSERT OR REPLACE INTO family VALUES(?, ?, ?)", (chat, name[:40], now().strftime("%Y-%m-%d %H:%M")))
        tg_send(f"👪 You are now in <b>{html.escape(owner_name())}</b>'s family.\n"
                f"If a pill is missed, you will get an alarm here.\n{FAMILY_HELP}", chat, keyboard=FAMILY_KEYBOARD)
        tg_send(f"👪 <b>{html.escape(name)}</b> joined your family list.")
        broadcast()


def tg_handle(chat: str, text: str, name: str = ""):
    cmd = text.split()[0].split("@")[0].lower() if text.strip() else ""
    arg = text.split()[1] if len(text.split()) > 1 else ""
    s = get_settings()

    # Приглашение из QR-кода
    if cmd == "/start" and arg.startswith("fam_"):
        tg_join_family(chat, name or "Family member", arg[4:])
        return

    # ПЕРВЫЙ чат, написавший только что подключённому боту, становится владельцем.
    # Потом /start из чужого чата владельца не меняет (бота может найти любой по имени).
    if not s["tg_chat"]:
        save_settings(tg_chat=chat, tg_name=name[:40])
        broadcast()
        tg_send(f"👋 Smart Pill Box connected! This chat will get your pill reminders.\n{OWNER_HELP}", chat)
        return

    # Родственник: только просмотр
    if chat != s["tg_chat"]:
        if not any(m["chat"] == chat for m in family_list()):
            tg_send("⛔ This box is linked to another chat.", chat, keyboard={"remove_keyboard": True})
        elif cmd == "/status":
            tg_send(tg_status_text(), chat, keyboard=FAMILY_KEYBOARD)
        elif cmd == "/today":
            tg_send(tg_today_text(), chat, keyboard=FAMILY_KEYBOARD)
        elif cmd == "/pulse":
            tg_send(tg_pulse_text(), chat, keyboard=FAMILY_KEYBOARD)
        elif cmd == "/stop":
            with db() as con:
                con.execute("DELETE FROM family WHERE chat=?", (chat,))
            tg_send("You left the family list. No more alarms.", chat, keyboard={"remove_keyboard": True})
            broadcast()
        else:
            tg_send(FAMILY_HELP, chat, keyboard=FAMILY_KEYBOARD)
        return

    # Владелец: всё
    box_cmd = {"/test": "test", "/demo": "demo", "/find": "find"}
    if cmd == "/start":
        tg_send(f"This chat is already linked. {OWNER_HELP}", chat)
    elif cmd == "/status":
        tg_send(tg_status_text(), chat)
    elif cmd == "/today":
        tg_send(tg_today_text(), chat)
    elif cmd == "/pulse":
        tg_send(tg_pulse_text(), chat)
    elif cmd == "/history":
        icons = {"taken": "✅", "missed": "❌", "skipped": "⏭"}
        rows = [f"{icons.get(h['event'], '·')} {h['date']} {h['pill']} {h['event']}" for h in history(8)]
        tg_send("<b>Last pills</b>\n" + ("\n".join(rows) or "No events yet"), chat)
    elif cmd == "/family":
        members = "\n".join(f"• {html.escape(m['name'])}" for m in family_list()) or "nobody yet"
        link = invite_link(s)
        tg_send(f"👪 <b>Family</b>\n{members}\n\nInvite link (or scan the QR on the website):\n{link or '—'}", chat)
    elif cmd in box_cmd:
        with lock:
            online, box_mode = state["device"] == "online", state["box"].get("mode")
        if not mqttc.is_connected():
            tg_send("Server is not connected to MQTT right now.", chat)
        elif not online:                          # команду никто не получит
            tg_send("📴 The box is offline (is the Wokwi simulation running?). Nothing was sent.", chat)
        elif cmd in ("/test", "/demo") and box_mode == "alert":
            tg_send("🔔 A pill is already ringing. Press ✅ Taken or ❌ Skip first.", chat)
        else:
            mqttc.publish(T_CMD, box_cmd[cmd], qos=1)
            tg_send({"/test": "💊 Test pill started: the red LED is on, the reminder comes in a moment.",
                     "/demo": "🎬 Live demo: reminder in 20 s, missed in 40 s — family gets the alarm.",
                     "/find": "📍 Find my box: the buzzer beeps and both LEDs blink for 10 seconds."}[cmd], chat)
    else:
        tg_send(OWNER_HELP, chat)


PILL_ACTIONS = {"taken": "✅ Taken", "snooze": "⏰ Remind in 10 min", "skip": "❌ Skipped"}
PILL_REPLIES = {"snooze": "⏰ OK, I will remind you again in 10 minutes.",
                "skip": "❌ Skipped. This pill is marked as skipped."}


def tg_button(q: dict):
    """Кнопки под напоминанием: Принял / Напомнить через 10 мин / Пропустить -> команда аптечке по MQTT.
    Ответ «принято + серия» придёт, когда аптечка подтвердит событием taken."""
    chat, data = str(q["message"]["chat"]["id"]), q.get("data", "")
    if data not in PILL_ACTIONS or chat != get_settings()["tg_chat"]:   # только владелец
        tg_api("answerCallbackQuery", callback_query_id=q["id"], text="⛔ Not your box")
        return
    with lock:
        mode = state["box"].get("mode") if state["device"] == "online" else None
    waiting = mode == "alert" or (mode == "missed" and data == "taken")
    if not waiting or not mqttc.is_connected():
        why = "The box is offline." if mode is None else "No pill is waiting right now."
        tg_api("answerCallbackQuery", callback_query_id=q["id"], text=why)
        return
    mqttc.publish(T_CMD, data, qos=1)
    tg_api("answerCallbackQuery", callback_query_id=q["id"], text=PILL_ACTIONS[data])
    tg_api("editMessageReplyMarkup", chat_id=chat, message_id=q["message"]["message_id"],
           reply_markup={"inline_keyboard": []})  # убрать кнопки: ответ уже дан
    if data in PILL_REPLIES:
        tg_send(PILL_REPLIES[data], chat)


def telegram_loop():
    """Long polling: один HTTP-запрос ждёт новые сообщения до 25 с -> почти нет трафика."""
    offset = 0
    while True:
        s = get_settings()
        if not s["tg_token"]:
            time.sleep(5)
            continue
        try:
            if not s["tg_bot"]:                     # имя бота нужно для ссылки в QR-коде
                me = tg_api("getMe") or {}
                save_settings(tg_bot=me.get("result", {}).get("username", ""))
                broadcast()
            res = tg_api("getUpdates", http_timeout=35, offset=offset, timeout=25,
                         allowed_updates=["message", "callback_query"])
            for upd in (res or {}).get("result", []):
                offset = upd["update_id"] + 1
                msg = upd.get("message", {})
                if "text" in msg:
                    tg_handle(str(msg["chat"]["id"]), msg["text"], msg.get("from", {}).get("first_name", ""))
                elif "callback_query" in upd:
                    tg_button(upd["callback_query"])
        except (OSError, ValueError, KeyError) as e:
            print("telegram polling error:", e)
            time.sleep(5)


# ================================ MQTT ======================================
def publish_settings(client):
    s = get_settings()
    client.publish(T_SCHEDULE, s["schedule"], qos=1, retain=True)
    client.publish(T_CONFIG, f"remind={s['remind']};timeout={s['timeout']};sound={s['sound']}", qos=1, retain=True)


def on_connect(client, userdata, flags, reason_code, properties=None):
    with lock:
        state["broker"] = not reason_code.is_failure
    if reason_code.is_failure:              # неверный пароль и т.п. -> paho сам попробует снова
        print(f"MQTT connect refused: {reason_code}")
        broadcast()
        return
    client.subscribe([(T_STATE, 1), (T_EVENT, 1), (T_STATUS, 1)])
    publish_settings(client)                # брокер хранит их (retained) для аптечки
    print(f"MQTT connected: {reason_code}")
    broadcast()


def on_disconnect(client, userdata, flags, reason_code, properties=None):
    with lock:
        state["broker"] = False
    print(f"MQTT disconnected: {reason_code} (auto-reconnect)")
    broadcast()


def on_message(client, userdata, msg):
    # Исключение здесь остановило бы сетевой поток paho (= MQTT больше не работает),
    # поэтому одно плохое сообщение никогда не выходит наружу.
    try:
        handle_message(msg)
    except Exception as e:                  # noqa: BLE001 — записать в лог и жить дальше
        print(f"bad MQTT message on {msg.topic}: {e!r}")


def handle_message(msg):
    text = msg.payload.decode(errors="replace").strip()
    note = None
    if msg.topic == T_STATE:
        try:
            box = json.loads(text)
        except ValueError:
            return
        if not isinstance(box, dict):
            return
        with lock:
            state["box"] = box
    elif msg.topic == T_STATUS:
        if text not in ("online", "offline"):
            return
        with lock:
            was, state["device"] = state["device"], text
        if was == "online" and text == "offline":
            note = notify("offline", {})
    elif msg.topic == T_EVENT:
        try:
            ev = clean_event(json.loads(text))
        except ValueError:
            return
        if ev is None:
            return
        if not ev["date"]:              # у аптечки ещё нет времени NTP -> время сервера
            ev["date"], ev["time"] = now().strftime("%Y-%m-%d"), now().strftime("%H:%M:%S")
        late = ev["event"] == "taken" and was_missed(ev["date"], ev["pill"])
        if not add_event(ev):
            return
        print("event:", ev)
        note = notify(ev["event"], {**ev, "late": late})
    else:
        return
    broadcast(note)


mqttc = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"pillbox-web-{uuid.uuid4().hex[:6]}")
mqttc.username_pw_set(MQTT_USER, MQTT_PASS)
mqttc.on_connect, mqttc.on_disconnect, mqttc.on_message = on_connect, on_disconnect, on_message
mqttc.reconnect_delay_set(1, 30)


# ================================ СТОРОЖ ====================================
def watchdog():
    """Раз в 30 с: (1) аптечка офлайн во время приёма — сервер сам отмечает пропуск;
    (2) воскресенье 20:00 — недельный отчёт «пульса» владельцу и семье."""
    last = now()
    while True:
        time.sleep(30)
        t = now()
        watchdog_check(last, t)
        weekly_report(t)
        last = t


def watchdog_check(last: datetime, t: datetime) -> None:
    """Каждая таблетка проверяется ровно один раз: когда её срок (время + таймаут + 2 мин)
    прошёл между двумя проверками. Поэтому ничего не выдумывается за время, когда сервер
    был выключен, а таблетка 23:55 правильно переходит через полночь."""
    s = get_settings()
    with lock:
        online = state["device"] == "online"
    if online:                                  # аптечка сама сообщает о приёме
        return
    grace = timedelta(minutes=int(s["timeout"]) + 2)
    for day in (t.date() - timedelta(days=1), t.date()):        # вчера: таблетки около полуночи
        for pill in filter(None, s["schedule"].split(",")):
            h, m = map(int, pill.split(":"))
            deadline = datetime(day.year, day.month, day.day, h, m, tzinfo=TZ) + grace
            if not (last < deadline <= t):
                continue
            date = day.strftime("%Y-%m-%d")
            if pill_has_result(date, pill):
                continue
            ev = {"event": "missed", "pill": pill, "date": date, "time": t.strftime("%H:%M:%S"),
                  "delay": -1, "src": "offline"}
            if add_event(ev):
                broadcast(notify("missed", ev))


def weekly_report(t: datetime) -> None:
    week = t.strftime("%G-W%V")
    if t.weekday() != 6 or t.hour < 20 or get_settings()["last_report"] == week:
        return
    save_settings(last_report=week)             # один отчёт в неделю, даже после перезапуска
    p = pulse()
    w = p["weeks"][-1]
    text = (f"📊 <b>Weekly pill pulse</b>\nScore: <b>{w['grade']}</b>"
            + (f" ({w['score']}/100), adherence {w['adherence']}%" if w["score"] is not None else " — no data")
            + f"\n🔥 Streak: <b>{p['streak']}</b> days")
    tg_send(text)
    tg_family(text.replace("Weekly pill pulse", f"{html.escape(owner_name())}'s week"))


# ================================ САЙТ ======================================
app = Flask(__name__)


@app.before_request
def require_password():
    """Необязательный вход. Без него любой в той же Wi-Fi сети мог бы управлять аптечкой."""
    if not PASSWORD:
        return None
    auth = request.authorization
    if auth and auth.password == PASSWORD:
        return None
    return Response("Login required", 401, {"WWW-Authenticate": 'Basic realm="Smart Pill Box"'})


@app.get("/")
def index():
    return render_template_string(PAGE)


@app.get("/api/state")
def api_state():
    return jsonify(snapshot())


@app.get("/qr.svg")
def qr():
    link = invite_link()
    svg = qr_svg(link) if link else ""
    return Response(svg, mimetype="image/svg+xml") if svg else ("", 404)


@app.post("/api/cmd")
def api_cmd():
    cmd = (request.get_json(silent=True) or {}).get("cmd", "")
    if cmd not in COMMANDS:
        return jsonify(error="unknown command"), 400
    if not mqttc.is_connected():
        return jsonify(error="MQTT broker is not connected"), 503
    mqttc.publish(T_CMD, cmd, qos=1)
    return jsonify(sent=cmd)


@app.post("/api/settings")
def api_settings():
    body = request.get_json(silent=True) or {}
    new = {}
    if "schedule" in body:
        new["schedule"] = normalize_schedule(str(body["schedule"]))
    for key, top in (("remind", 120), ("timeout", 180)):
        if key in body:
            try:
                new[key] = max(1, min(top, int(body[key])))
            except (TypeError, ValueError):
                return jsonify(error=f"{key} must be a number"), 400
    for key in ("notify_due", "notify_missed", "sound", "voice"):
        if key in body:
            new[key] = "1" if body[key] else "0"
    if "tg_token" in body and str(body["tg_token"]).strip() != "":
        token = str(body["tg_token"]).strip()
        if not all(c.isalnum() or c in ":-_" for c in token):
            return jsonify(error="bad Telegram token"), 400
        new.update(tg_token=token, tg_chat="", tg_name="", tg_bot="")   # новый бот -> снова Start
    if body.get("tg_unlink"):
        new.update(tg_token="", tg_chat="", tg_name="", tg_bot="")
    save_settings(**new)
    if mqttc.is_connected():
        publish_settings(mqttc)
    broadcast()
    return jsonify(saved={k: v for k, v in new.items() if k != "tg_token"})


@app.post("/api/family")
def api_family():
    """Убрать родственника или выпустить новый код (старый QR перестаёт работать)."""
    body = request.get_json(silent=True) or {}
    if body.get("remove"):
        with db() as con:
            con.execute("DELETE FROM family WHERE chat=?", (str(body["remove"]),))
    if body.get("new_code"):
        save_settings(family_code=secrets.token_hex(4))
    broadcast()
    return jsonify(ok=True)


@app.post("/api/test-push")
def api_test_push():
    tg_send("✅ Test: notifications work!", voice="Test. Voice messages work.")
    return jsonify(ok=bool(get_settings()["tg_chat"]))


@app.get("/events")
def events():
    q: queue.Queue = queue.Queue(maxsize=20)
    with lock:
        clients.add(q)

    def stream():
        try:
            yield f"data: {json.dumps(snapshot())}\n\n"
            while True:
                try:
                    yield f"data: {q.get(timeout=15)}\n\n"
                except queue.Empty:
                    yield ": ping\n\n"          # держит соединение живым
        finally:
            with lock:
                clients.discard(q)
    return Response(stream(), mimetype="text/event-stream", headers={"Cache-Control": "no-cache"})


# ================================ ДЕМО-ИСТОРИЯ ==============================
def seed_demo_history(days=27):
    """python app.py --demo-data: история за ~4 недели, чтобы на защите «пульс» не был пустым.
    Почти всё принято, 2 пропуска давно -> серия около 12 дней. Повторный запуск ничего не дублирует."""
    rnd = random.Random(16)
    schedule = get_settings()["schedule"].split(",")
    today = now().date()
    for back in range(days, 0, -1):
        day = today - timedelta(days=back)
        for pill in schedule:
            missed = back in (13, 22) and pill == schedule[-1]
            delay = rnd.choice([20, 45, 70, 110, 160, 240, 420, 600])
            h, m = map(int, pill.split(":"))
            at = datetime(day.year, day.month, day.day, h, m) + timedelta(seconds=delay if not missed else 1800)
            add_event({"event": "missed" if missed else "taken", "pill": pill, "date": day.isoformat(),
                       "time": at.strftime("%H:%M:%S"), "delay": -1 if missed else delay,
                       "src": "schedule", "via": "" if missed else "button"})
    print("demo history added:", pulse()["streak"], "day streak")


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Smart Pill Box</title>
<style>
:root{--bg:#f4f6fb;--card:#fff;--ink:#16202c;--mute:#6b7685;--line:#e3e8ef;--pri:#2563eb;--ok:#16a34a;--bad:#dc2626;--warn:#f59e0b}
*{box-sizing:border-box}body{margin:0;font:15px/1.45 system-ui,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--ink)}
header{display:flex;align-items:center;gap:14px;padding:16px 24px;background:#0f172a;color:#fff}
header h1{font-size:20px;margin:0}header .sp{flex:1}
.pill{display:inline-flex;align-items:center;gap:6px;padding:3px 10px;border-radius:99px;font-size:13px;background:#1e293b}
.dot{width:9px;height:9px;border-radius:50%;background:#64748b}.on .dot{background:#22c55e}.off .dot{background:#ef4444}
main{max-width:1180px;margin:auto;padding:20px;display:grid;gap:16px;grid-template-columns:repeat(12,1fr)}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:18px}
.card h2{margin:0 0 12px;font-size:15px;color:var(--mute);text-transform:uppercase;letter-spacing:.04em}
.c4{grid-column:span 4}.c5{grid-column:span 5}.c7{grid-column:span 7}.c8{grid-column:span 8}.c12{grid-column:span 12}
@media(max-width:900px){.c4,.c5,.c7,.c8{grid-column:span 12}}
#hero{display:flex;gap:18px;align-items:center}
#modeBox{width:120px;height:120px;border-radius:24px;display:grid;place-items:center;font-size:52px;background:#e2e8f0;flex:none}
.idle #modeBox{background:#dcfce7}.alert #modeBox{background:#fee2e2;animation:pulse 1s infinite}.missed #modeBox{background:#fecaca}
@keyframes pulse{50%{transform:scale(1.06)}}
#modeText{font-size:26px;font-weight:700}.kv{display:grid;grid-template-columns:auto 1fr;gap:4px 14px;margin-top:8px;color:var(--mute)}.kv b{color:var(--ink)}
button{font:inherit;border:0;border-radius:10px;padding:10px 14px;cursor:pointer;background:#e8eefc;color:#1e3a8a;font-weight:600}
button:hover{filter:brightness(.95)}button.pri{background:var(--pri);color:#fff}button.bad{background:#fee2e2;color:#991b1b}
button.demo{background:#0f172a;color:#fff}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:10px}
input[type=time],input[type=number],input[type=text],input[type=password]{font:inherit;padding:8px 10px;border:1px solid var(--line);border-radius:9px}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin:10px 0}.chip{background:#eef2ff;border-radius:99px;padding:5px 6px 5px 12px;display:flex;gap:6px;align-items:center;font-weight:600}
.chip button{padding:2px 8px;border-radius:99px;background:#c7d2fe}
.row{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:8px}
table{width:100%;border-collapse:collapse}td,th{padding:7px 6px;border-bottom:1px solid var(--line);text-align:left}th{color:var(--mute);font-weight:600;font-size:13px}
.st{padding:2px 9px;border-radius:99px;font-size:13px;font-weight:600}.taken{background:#dcfce7;color:#166534}.missed{background:#fee2e2;color:#991b1b}
.ringing{background:#fef3c7;color:#92400e}.upcoming,.no,.skipped{background:#f1f5f9;color:#475569}
.big{font-size:44px;font-weight:800;line-height:1.1}.bars{display:flex;gap:8px;align-items:flex-end;height:110px;margin-top:10px}
.bar{flex:1;display:flex;flex-direction:column-reverse;border-radius:6px;overflow:hidden;background:#f1f5f9;height:100%}
.bar i{display:block}.bar .t{background:#22c55e}.bar .m{background:#ef4444}.bar .s{background:#94a3b8}.lbl{display:flex;gap:8px}.lbl span{flex:1;text-align:center;font-size:12px;color:var(--mute)}
.streak{display:flex;gap:14px;align-items:center}.flame{font-size:46px}
.days{display:flex;gap:6px;margin:14px 0 6px}.days div{flex:1;text-align:center;font-size:12px;color:var(--mute)}
.days i{display:block;height:26px;border-radius:8px;margin-bottom:3px;background:#f1f5f9}.days .good i{background:#22c55e}.days .bad i{background:#ef4444}
.weeks{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-top:10px}
.wk{border:1px solid var(--line);border-radius:10px;padding:8px;text-align:center}.wk b{display:block;font-size:24px}
.gA{color:#16a34a}.gB{color:#2563eb}.gC{color:#d97706}.gD{color:#dc2626}
.fam{display:flex;gap:18px;align-items:flex-start}.qr{width:150px;height:150px;flex:none;border:1px solid var(--line);border-radius:12px;display:grid;place-items:center;overflow:hidden;color:var(--mute);font-size:12px;text-align:center;padding:6px}
.qr img{width:100%;height:100%}.member{display:flex;justify-content:space-between;align-items:center;padding:5px 0;border-bottom:1px solid var(--line)}
.member button{padding:3px 10px}
#toast{position:fixed;right:20px;bottom:20px;background:#0f172a;color:#fff;padding:14px 18px;border-radius:12px;display:none;max-width:340px}
small{color:var(--mute)}
</style></head><body>
<header><h1>💊 Smart Pill Box</h1><span class="sp"></span>
 <span id="pBroker" class="pill"><span class="dot"></span>Server ↔ MQTT</span>
 <span id="pDevice" class="pill"><span class="dot"></span>Box</span>
 <span class="pill">🕒 <span id="clock">--:--</span></span></header>
<main>
 <section class="card c7" id="heroCard"><h2>Box now (monitor)</h2>
  <div id="hero"><div id="modeBox">⏳</div><div><div id="modeText">Waiting for the box…</div>
   <div class="kv"><span>LEDs</span><b id="kLid">—</b><span>Next pill</span><b id="kNext">—</b>
   <span>Sound</span><b id="kSound">—</b><span>Wi-Fi signal</span><b id="kRssi">—</b></div>
   <div class="row" id="alertBtns" style="display:none"><button class="pri" onclick="cmd('taken')">✅ Taken</button>
    <button onclick="cmd('snooze')">⏰ Remind in 10 min</button><button class="bad" onclick="cmd('skip')">❌ Skip</button></div></div></div></section>
 <section class="card c5"><h2>Remote control</h2>
  <div class="grid2">
   <button class="pri" onclick="cmd('test')">💊 Pill now (test)</button>
   <button class="demo" onclick="cmd('demo')">🎬 Live demo</button>
   <button onclick="cmd('find')">📍 Find my box</button>
   <button onclick="cmd('sync')">🔄 Refresh</button></div>
  <small>Live demo: reminder after 20 s, missed after 40 s → family gets the alarm. Not counted in statistics.</small></section>

 <section class="card c5"><h2>Schedule</h2>
  <div class="chips" id="chips"></div>
  <div class="row"><input type="time" id="newTime"><button class="pri" onclick="addTime()">Add</button>
   <button onclick="addInOneMinute()">+ in 1 minute</button></div>
  <div class="row"><label>Remind after <input type="number" id="remind" min="1" max="120" style="width:64px"> min</label>
   <label>Missed after <input type="number" id="timeout" min="1" max="180" style="width:64px"> min</label>
   <button onclick="saveCfg()">Save</button></div>
  <small>Saved on the broker (retained), so the box gets it even after a reboot.</small></section>
 <section class="card c7"><h2>Today</h2><table><thead><tr><th>Pill</th><th>Status</th><th>Reaction time</th></tr></thead><tbody id="today"></tbody></table></section>

 <section class="card c5"><h2>Pill pulse</h2>
  <div class="streak"><div class="flame">🔥</div><div><div class="big" id="streak">0</div>
   <small>days in a row without a miss · best <b id="best">0</b></small></div></div>
  <div class="days" id="days"></div>
  <div class="weeks" id="weeks"></div>
  <small>Weekly score = adherence 80% + on time (first 5 min) 20%. A ≥ 90 · B ≥ 75 · C ≥ 60.</small></section>
 <section class="card c7"><h2>Family · live demo</h2>
  <div class="fam"><div class="qr" id="qr"></div><div style="flex:1">
   <div>Scan the code → press <b>Start</b> in Telegram → you are in the family and get an alarm when a pill is missed.</div>
   <div id="famList" style="margin-top:10px"></div>
   <div class="row"><button onclick="post('/api/family',{new_code:true}).then(()=>toast('New invite code: the old QR no longer works'))">New code</button>
    <small id="famLink"></small></div></div></div></section>

 <section class="card c4"><h2>Adherence · 7 days</h2><div class="big" id="pct">—</div>
  <small id="pctSub"></small><div class="bars" id="bars"></div><div class="lbl" id="barLbl"></div></section>
 <section class="card c8"><h2>History</h2><div style="max-height:330px;overflow:auto"><table><thead><tr><th>Date</th><th>Pill</th><th>Result</th><th>At</th><th>Reaction</th><th>Source</th></tr></thead><tbody id="hist"></tbody></table></div></section>

 <section class="card c12"><h2>Notifications and sound</h2>
  <div class="row"><button onclick="Notification.requestPermission()">Allow browser notifications</button>
   <label><input type="checkbox" id="nDue"> when it's time</label><label><input type="checkbox" id="nMiss"> when missed</label>
   <label><input type="checkbox" id="nSound"> 🔊 melodies on the box</label><label><input type="checkbox" id="nVoice"> 🎙 voice messages in Telegram</label></div>
  <div class="row"><button onclick="saveNotify()">Save</button><button onclick="post('/api/test-push',{}).then(()=>toast('Test sent to Telegram'))">Send test</button></div>
  <div class="row" style="margin-top:14px">Telegram bot token: <input type="password" id="tgToken" placeholder="123456:ABC… from @BotFather" style="width:320px">
   <button onclick="saveTg()">Connect bot</button><button onclick="post('/api/settings',{tg_unlink:true}).then(()=>toast('Bot removed'))">Remove</button>
   <span id="tgState"></span></div>
  <small>@BotFather → /newbot → paste the token here → open your bot and press <b>Start</b>. Commands: /status /today /pulse /history /test /demo /find /family</small></section>
</main><div id="toast"></div>
<script>
let S=null, edited=false, qrKey='';
const $=id=>document.getElementById(id);
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmtDelay=d=>d<0?'—':d<60?d+' s':Math.floor(d/60)+' min '+(d%60)+' s';
function post(u,b){return fetch(u,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}).then(r=>r.json())}
function toast(t){const e=$('toast');e.textContent=t;e.style.display='block';clearTimeout(e._t);e._t=setTimeout(()=>e.style.display='none',3500)}
function cmd(c){post('/api/cmd',{cmd:c}).then(r=>toast(r.error||('Sent: '+c)))}
function sched(){return S.settings.schedule?S.settings.schedule.split(','):[]}
function saveSched(list){post('/api/settings',{schedule:list.join(',')})}
function addTime(){const v=$('newTime').value;if(v)saveSched([...sched(),v])}
function addInOneMinute(){const d=new Date(Date.now()+60000+(new Date().getTimezoneOffset()+300)*60000);
 saveSched([...sched(),String(d.getHours()).padStart(2,'0')+':'+String(d.getMinutes()).padStart(2,'0')]);toast('Pill added in 1 minute')}
function delTime(t){saveSched(sched().filter(x=>x!==t))}
function saveCfg(){edited=false;post('/api/settings',{remind:$('remind').value,timeout:$('timeout').value}).then(()=>toast('Saved'))}
function saveTg(){const t=$('tgToken').value.trim();if(!t)return;post('/api/settings',{tg_token:t}).then(r=>{$('tgToken').value='';toast(r.error||'Bot saved — now press Start in Telegram')})}
function saveNotify(){edited=false;post('/api/settings',{notify_due:$('nDue').checked,notify_missed:$('nMiss').checked,sound:$('nSound').checked,voice:$('nVoice').checked}).then(()=>toast('Saved'))}
document.querySelectorAll('input').forEach(i=>i.addEventListener('input',()=>edited=true));
function pill(id,on,text){const e=$(id);e.className='pill '+(on?'on':'off');e.lastChild.textContent=' '+text}
function render(s){
 S=s;const b=s.box||{},online=s.device==='online',demo=b.src==='demo';
 pill('pBroker',s.broker,'Server ↔ MQTT');pill('pDevice',online,online?'Box online':'Box offline');
 $('clock').textContent=(b.clock&&online)?b.clock:s.server_time.slice(0,5);
 const mode=online?(['idle','alert','missed'].includes(b.mode)?b.mode:'idle'):'offline';$('heroCard').className='card c7 '+mode;
 const tag=demo?' · live demo':'';
 const M={idle:['✅','All good — waiting for the next pill'],alert:['🔔','TIME TO TAKE PILL '+(b.pill||'')+tag],missed:['⚠️','Pill missed '+(b.pill||'')+tag],offline:['📴','Box is offline']};
 $('alertBtns').style.display=mode==='alert'?'flex':'none';
 $('modeBox').textContent=M[mode][0];S._title=M[mode][1];S._alert=mode==='alert'&&b.left>=0;S._at=Date.now();tick();
 $('kLid').textContent={idle:'🟢 green',alert:'🔴 red',missed:'🔴🟢 blinking',offline:'—'}[mode];$('kNext').textContent=b.next||'—';
 $('kSound').textContent=online?(b.sound?'🔊 melodies on':'🔇 muted'):'—';
 $('kRssi').textContent=b.rssi?b.rssi+' dBm':'—';
 $('chips').innerHTML=sched().map(t=>`<span class="chip">${t}<button onclick="delTime('${t}')">✕</button></span>`).join('')||'<small>No pills yet</small>';
 if(!edited){$('remind').value=s.settings.remind;$('timeout').value=s.settings.timeout;
  $('nDue').checked=s.settings.notify_due==='1';$('nMiss').checked=s.settings.notify_missed==='1';
  $('nSound').checked=s.settings.sound==='1';$('nVoice').checked=s.settings.voice==='1'}
 $('today').innerHTML=s.today.map(d=>`<tr><td><b>${esc(d.pill)}</b></td><td><span class="st ${esc(d.status.split(' ')[0])}">${esc(d.status)}</span></td><td>${d.status==='taken'?fmtDelay(d.delay):'—'}</td></tr>`).join('')||'<tr><td colspan=3><small>No schedule</small></td></tr>';
 $('hist').innerHTML=s.history.map(h=>`<tr><td>${esc(h.date)}</td><td>${esc(h.pill)}</td><td><span class="st ${esc(h.event)}">${esc(h.event)}</span></td><td>${esc(h.time)}</td><td>${h.event==='taken'?fmtDelay(h.delay):'—'}</td><td><small>${esc(h.src)}${h.via==='button'?' · button':h.via==='remote'?' · Telegram/web':''}</small></td></tr>`).join('')||'<tr><td colspan=6><small>No events yet</small></td></tr>';
 $('tgState').innerHTML=!s.settings.tg_ready?'<small>not connected</small>':(s.settings.tg_chat?'<span class="st taken">✓ connected</span>':'<span class="st ringing">press Start in your bot</span>');
 const st=s.stats;$('pct').textContent=st.percent===null?'—':st.percent+'%';
 $('pctSub').textContent=`${st.taken} taken · ${st.missed} missed · ${st.skipped} skipped`+(st.avg_delay!==null?` · avg reaction ${fmtDelay(st.avg_delay)}`:'');
 const mx=Math.max(1,...st.days.map(d=>d.taken+d.missed+d.skipped));
 $('bars').innerHTML=st.days.map(d=>`<div class="bar" title="${d.date}: ${d.taken} taken, ${d.missed} missed, ${d.skipped} skipped"><i class="t" style="height:${100*d.taken/mx}%"></i><i class="m" style="height:${100*d.missed/mx}%"></i><i class="s" style="height:${100*d.skipped/mx}%"></i></div>`).join('');
 $('barLbl').innerHTML=st.days.map(d=>`<span>${d.date.slice(8)}</span>`).join('');
 const p=s.pulse;$('streak').textContent=p.streak;$('best').textContent=p.best;
 $('days').innerHTML=p.last7.map(d=>`<div class="${d.status}" title="${d.date}"><i></i>${d.day}</div>`).join('');
 $('weeks').innerHTML=p.weeks.map(w=>`<div class="wk"><small>week ${w.week}</small><b class="g${w.grade}">${w.grade}</b><small>${w.score===null?'no data':w.score+'/100'}</small></div>`).join('');
 const key=s.invite;if(key!==qrKey){qrKey=key;$('qr').innerHTML=key?`<img src="/qr.svg?k=${encodeURIComponent(key)}" alt="QR" onerror="this.parentNode.textContent='pip install qrcode'">`:'Connect the Telegram bot first'}
 $('famLink').innerHTML=key?`<a href="${esc(key)}" target="_blank">${esc(key)}</a>`:'';
 $('famList').innerHTML=s.family.map(m=>`<div class="member"><span>👤 <b>${esc(m.name)}</b> <small>since ${esc(m.added)}</small></span><button class="bad" onclick="post('/api/family',{remove:'${esc(m.chat)}'})">Remove</button></div>`).join('')||'<small>Nobody yet — scan the code with a phone.</small>';
 if(s.notify){toast(s.notify.title+' — '+s.notify.text);if(window.Notification&&Notification.permission==='granted')new Notification(s.notify.title,{body:s.notify.text})}
}
function tick(){if(!S)return;let t=S._title;if(S._alert){const l=Math.max(0,S.box.left-Math.floor((Date.now()-S._at)/1000));
 t+=` · ${Math.floor(l/60)}:${String(l%60).padStart(2,'0')} left`}$('modeText').textContent=t}
setInterval(tick,1000);
const es=new EventSource('/events');es.onmessage=e=>render(JSON.parse(e.data));
</script></body></html>"""

# ================================ ЗАПУСК ====================================
if __name__ == "__main__":
    if "--demo-data" in sys.argv:
        seed_demo_history()
        sys.exit()
    mqttc.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    mqttc.loop_start()
    threading.Thread(target=watchdog, daemon=True).start()
    threading.Thread(target=telegram_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=5000, threaded=True)
