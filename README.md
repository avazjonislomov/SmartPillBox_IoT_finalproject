# 💊 Smart Pill Box — IoT Final Project

**Author:** Avazjon Islomov · **Stack:** ESP32 · MQTT · Python Flask · Telegram Bot · **Version:** 1.6

A smart medicine box that reminds you to take your pills on time. The ESP32 box lights an LED and plays a melody when it's pill time, the website shows everything live, and a Telegram bot sends reminders (even voice messages). If a pill is missed, the whole family gets an alert.

> 📖 Full documentation in Russian: [`final-project/README.md`](final-project/README.md)

---

## ✨ Features

- ⏰ **Pill schedule** set from the website (e.g. `08:00, 14:00, 21:00`), sent to the box over MQTT (retained, survives reboot)
- 🔴🟢 **LED + buzzer signals** on the box: red = time to take a pill, green = taken, both blinking = missed
- 🔘 **"Taken" button** on the board (BOOT / GPIO0) or in Telegram
- 🤖 **Telegram bot** with buttons ✅ Taken / ⏰ Remind in 10 min / ❌ Skip and **voice messages** (gTTS)
- 👪 **Family alerts**: relatives join by scanning a QR code and get notified if a pill is missed
- 📊 **Live dashboard**: online/offline status, history, reaction time, 7-day adherence %, streak 🔥 and weekly grade A/B/C/D
- 🔎 **Find my box**: buzzer beeps and LEDs blink for 10 seconds
- 📴 **Works offline**: the schedule is kept in memory, events are queued and sent after reconnecting

## ✅ How it meets the requirements

| Requirement | Implementation |
|---|---|
| Works over the Internet (IoT) | ESP32 → Wi-Fi → MQTT broker → website; time from NTP |
| Device + interface | ESP32 box (2 LEDs + buzzer) + web dashboard (works on phone) + Telegram bot |
| Remote **control** | Schedule, Taken / Snooze / Skip, Pill now, Live demo, Find my box, sound on/off |
| Remote **monitoring** | Live status, current state, next pill, history, adherence %, streak, family list |
| MQTT | Retained messages, Last Will (`offline`), QoS 1 for commands, event queue + duplicate protection |

## 🏗 Architecture

```
┌──────────────┐   Wi-Fi / MQTT   ┌──────────────┐   MQTT   ┌────────────────────┐   HTTPS   ┌──────────────┐
│  ESP32 box   │ ───────────────► │ MQTT broker  │ ◄──────► │ Flask web server   │ ────────► │ Telegram bot │
│ LEDs, buzzer │ ◄─────────────── │              │          │ SQLite + dashboard │           │  + family    │
│ button (BOOT)│                  └──────────────┘          └────────────────────┘           └──────────────┘
```

## 📁 Repository structure

```
final-project/
├── firmware/            ESP32 firmware (PlatformIO + Wokwi)
│   ├── src/main.cpp     all firmware code in one file
│   ├── platformio.ini
│   ├── diagram.json     Wokwi circuit
│   └── wokwi.toml
├── web/
│   ├── app.py           Flask website + Telegram bot in one file
│   └── requirements.txt
├── wiring/wiring.png    step-by-step wiring picture
└── README.md            full documentation (Russian)
```

## 🔌 Wiring

Parts: **ESP32, 2 LEDs (red, green), 2 × 220 Ω resistors, passive buzzer**

| Part | Connection |
|---|---|
| Red LED | GPIO 26 → 220 Ω → LED → GND |
| Green LED | GPIO 27 → 220 Ω → LED → GND |
| Passive buzzer | `+` → GPIO 25, `−` → GND |
| "Taken" button | BOOT button on the board (GPIO 0), nothing to connect |

![Wiring](final-project/wiring/wiring.png)

## 🚀 How to run

### 1. Firmware (VS Code + PlatformIO + Wokwi)

1. Open the `final-project/firmware` folder in VS Code.
2. Click **Build** (PlatformIO ✓), then `F1 → Wokwi: Start Simulator`.
3. For a real board: set `#define USE_WOKWI 0` in `src/main.cpp`, enter your Wi-Fi name and password, then **Upload** and **Monitor**.

### 2. Website

```bash
cd final-project/web
pip install -r requirements.txt
python app.py                # open http://127.0.0.1:5000
python app.py --demo-data    # optional: add 4 weeks of sample history
```

### 3. Telegram bot

1. In Telegram open **@BotFather** → `/newbot` → copy the token.
2. On the website paste it into **Telegram bot token** → **Connect bot**.
3. Open your bot and press **Start**.

Owner commands: `/status` `/today` `/pulse` `/history` `/test` `/demo` `/find` `/family`

## 📡 MQTT topics

| Topic | Publisher | Payload |
|---|---|---|
| `ttpu/islomov/pillbox/schedule` | website (retained) | `08:00,14:00,21:00` |
| `ttpu/islomov/pillbox/config` | website (retained) | `remind=10;timeout=30;sound=1` |
| `ttpu/islomov/pillbox/cmd` | website / bot | `test` `demo` `find` `sync` `taken` `snooze` `skip` |
| `ttpu/islomov/pillbox/state` | box (retained) | JSON: mode, next pill, sound, RSSI… |
| `ttpu/islomov/pillbox/event` | box | JSON: `due` / `reminder` / `taken` / `missed` / `skipped` |
| `ttpu/islomov/pillbox/status` | box (Last Will) | `online` / `offline` |

---

Made by **Avazjon Islomov** · TTPU · IoT course final project
