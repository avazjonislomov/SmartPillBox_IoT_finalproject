
// ============================== 1. НАСТРОЙКИ ===============================
#define USE_WOKWI 1 // 1 = симулятор Wokwi, 0 = настоящая плата

#if USE_WOKWI
#define WIFI_SSID "Wokwi-GUEST"
#define WIFI_PASS ""
#else
#define WIFI_SSID "Iphone 16" // свой Wi-Fi
#define WIFI_PASS "Avazzz7774"
#endif

#define MQTT_HOST "turin.iotserver.uz"
#define MQTT_PORT 2890
#define MQTT_USER "userTTPU"
#define MQTT_PASS "mqttpass"

#define FW_VERSION "1.6"
#define TZ_INFO "<+05>-5" // Ташкент, UTC+5, без перехода на летнее время

#define BASE "ttpu/islomov/pillbox"
#define T_CMD BASE "/cmd"
#define T_SCHEDULE BASE "/schedule"
#define T_CONFIG BASE "/config"
#define T_STATE BASE "/state"
#define T_EVENT BASE "/event"
#define T_STATUS BASE "/status"

// ============================== 2. БИБЛИОТЕКИ ==============================
#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <time.h>

// ============================== 3. ЖЕЛЕЗО ==================================
// Каждый LED: пин -> 220 Ом -> длинная ножка, короткая -> GND.
// Зуммер (пассивный): «+» -> GPIO 25, «-» -> GND.
const uint8_t PIN_LED_RED = 26;   // «пора выпить таблетку»
const uint8_t PIN_LED_GREEN = 27; // «принял» / всё хорошо, онлайн
const uint8_t PIN_BUZZER = 25;    // мелодии
const uint8_t PIN_BUTTON = 0;     // кнопка BOOT на плате (замыкает на GND)
const uint8_t BUZZER_CH = 0;      // канал аппаратного ШИМ (LEDC) для зуммера

const uint32_t DEBOUNCE_MS = 30;
const uint32_t HEARTBEAT_MS = 60000;     // состояние минимум раз в минуту
const uint32_t SNOOZE_MS = 10 * 60000UL; // «Remind in 10 min»
const uint32_t DEMO_REMIND_MS = 20000;   // живое демо: напоминание через 20 с
const uint32_t DEMO_MISS_MS = 40000;     // живое демо: пропуск через 40 с
const uint8_t MAX_PILLS = 8;
const uint8_t EVENT_QUEUE = 8;

// ============================== 4. СОСТОЯНИЕ ===============================
WiFiClient netClient;
PubSubClient mqtt(netClient);

char clientId[32];
uint32_t nowMs = 0; // millis(), прочитанный ОДИН раз в начале loop()

volatile bool btnLatch = false; // ставит прерывание, читает buttonTask
uint32_t mqttLastTry = 0, mqttBackoff = 0;

enum Mode : uint8_t
{
    IDLE,
    ALERT,
    MISSED
};
const char *const MODE_NAME[] = {"idle", "alert", "missed"};

Mode mode = IDLE;
uint16_t pills[MAX_PILLS]; // минуты от полуночи, по возрастанию
uint8_t pillCount = 0;
char scheduleText[64] = ""; // расписание как текст (для JSON состояния)

uint16_t remindMin = 10;  // из config: напоминание через 10 мин
uint16_t timeoutMin = 30; // из config: пропуск через 30 мин
bool soundOn = true;      // из config: мелодии включены

char pillLabel[6] = "--:--";   // таблетка, которая звенит / пропущена сейчас
char pillDate[11] = "";        // её дата (таблетку 23:55 могут принять в 00:03)
char pillSrc[10] = "schedule"; // schedule | remote | demo
uint32_t alertStart = 0;       // nowMs начала приёма
uint32_t remindAt = 0;         // nowMs напоминания
bool remindDue = false;        // напоминание ещё не отправлено
uint32_t missedAfter = 0;      // через сколько мс от alertStart будет MISSED
int lastMinute = -1;           // чтобы каждая таблетка срабатывала один раз

uint32_t findUntil = 0; // «Find my box»: мигать до этого момента
bool stateDirty = true;
uint32_t lastStateAt = 0;

char eventQueue[EVENT_QUEUE][170]; // события, ждущие MQTT
uint8_t eqHead = 0, eqCount = 0;

char statusShown[40] = ""; // последняя строка статуса в Serial

// ============================== 5. ВРЕМЯ ===================================
// Не блокирует: false, пока NTP не дал настоящее время.
bool nowTm(struct tm &t)
{
    time_t s = time(nullptr);
    if (s < 1700000000)
        return false;
    localtime_r(&s, &t);
    return true;
}

void fmtMinutes(uint16_t m, char *out) { snprintf(out, 6, "%02u:%02u", (m / 60) % 24, m % 60); }

// Следующая таблетка после текущей минуты (после последней — первая завтра). -1 = нет.
int nextPill(int minuteNow)
{
    if (!pillCount)
        return -1;
    for (uint8_t i = 0; i < pillCount; i++)
        if (pills[i] > minuteNow)
            return pills[i];
    return pills[0];
}

// ============================== 6. МЕЛОДИИ (зуммер) ========================
// Мелодия = массив нот {частота Гц, длительность мс}, 0 Гц = пауза,
// длительность 0 = конец. melodyTask() переключает ноты по времени, без delay().
struct Note
{
    uint16_t hz, ms;
};

const Note MEL_DUE[] = {{988, 160}, {0, 60}, {1319, 380}, {0, 300}, {988, 160}, {0, 60}, {1319, 380}, {0, 0}};
const Note MEL_REMIND[] = {{880, 120}, {0, 90}, {880, 120}, {0, 90}, {880, 120}, {0, 0}};
const Note MEL_TAKEN[] = {{1047, 110}, {1319, 110}, {1568, 110}, {2093, 280}, {0, 0}};
const Note MEL_MISSED[] = {{784, 260}, {0, 60}, {659, 260}, {0, 60}, {523, 520}, {0, 0}};
const Note MEL_FIND[] = {{2000, 90}, {0, 110}, {2000, 90}, {0, 110}, {2000, 90}, {0, 110}, {2000, 90}, {0, 0}};

const Note *melody = nullptr; // что играет сейчас (nullptr = тишина)
uint8_t noteIdx = 0;
uint32_t noteAt = 0; // когда началась текущая нота

void playMelody(const Note *m)
{
    if (!soundOn)
        return;
    melody = m;
    noteIdx = 0;
    noteAt = nowMs;
    ledcWriteTone(BUZZER_CH, m[0].hz);
}

void melodyTask(uint32_t now)
{
    if (!melody || now - noteAt < melody[noteIdx].ms)
        return;
    noteIdx++;
    noteAt = now;
    if (melody[noteIdx].ms == 0)
    { // конец мелодии
        melody = nullptr;
        ledcWriteTone(BUZZER_CH, 0);
        return;
    }
    ledcWriteTone(BUZZER_CH, melody[noteIdx].hz);
}

// ============================== 7. СВЕТОДИОДЫ ==============================
// LED считаются из режима на каждом проходе loop(): одно место, нет конфликтов.
//   ALERT  : только красный          -> «выпей таблетку»
//   IDLE   : только зелёный          -> принял / всё хорошо (онлайн)
//            зелёный мигает раз в 2 с -> нет связи
//   MISSED : красный и зелёный по очереди -> «пропустил»
//   FIND   : оба мигают вместе 10 с
void indicatorTask(uint32_t now)
{
    bool red = false, green = false;

    if (findUntil && (int32_t)(findUntil - now) > 0)
    {
        red = green = (now / 150) % 2;
    }
    else
    {
        findUntil = 0;
        switch (mode)
        {
        case ALERT:
            red = true;
            break;
        case MISSED:
            red = (now / 300) % 2;
            green = !red;
            break;
        default:
            green = mqtt.connected() ? true : (now % 2000) < 100;
            break;
        }
    }
    digitalWrite(PIN_LED_RED, red);
    digitalWrite(PIN_LED_GREEN, green);
}

// ============================== 8. MQTT: события и состояние ===============
// Событие кладётся в очередь; если очередь полна, выбрасывается самое старое.
void sendEvent(const char *type, int delaySec = -1, const char *via = "box")
{
    struct tm t;
    char hms[9] = "";
    if (nowTm(t))
        strftime(hms, sizeof hms, "%H:%M:%S", &t);
    if (eqCount == EVENT_QUEUE)
    {
        eqHead = (eqHead + 1) % EVENT_QUEUE;
        eqCount--;
    }
    char *json = eventQueue[(eqHead + eqCount) % EVENT_QUEUE];
    snprintf(json, sizeof eventQueue[0],
             "{\"event\":\"%s\",\"pill\":\"%s\",\"date\":\"%s\",\"time\":\"%s\",\"delay\":%d,\"src\":\"%s\",\"via\":\"%s\"}",
             type, pillLabel, pillDate, hms, delaySec, pillSrc, via);
    eqCount++;
    Serial.printf("[EVENT] %s\n", json);
}

// Отправляет очередь, пока есть связь.
void eventTask()
{
    while (eqCount && mqtt.connected())
    {
        if (!mqtt.publish(T_EVENT, eventQueue[eqHead]))
            break;
        eqHead = (eqHead + 1) % EVENT_QUEUE;
        eqCount--;
    }
}

// Состояние (retained): только при изменении (не чаще 5 раз в секунду) + раз в минуту.
void stateTask(uint32_t now)
{
    if (!mqtt.connected())
        return;
    if (!stateDirty && now - lastStateAt < HEARTBEAT_MS)
        return;
    if (stateDirty && now - lastStateAt < 200)
        return;

    struct tm t;
    char clock[6] = "--:--", next[6] = "--:--";
    if (nowTm(t))
    {
        int m = t.tm_hour * 60 + t.tm_min;
        fmtMinutes(m, clock);
        int n = nextPill(m);
        if (n >= 0)
            fmtMinutes(n, next);
    }
    int left = mode == ALERT ? (int)(missedAfter / 1000) - (int)((now - alertStart) / 1000) : -1;

    char json[340];
    snprintf(json, sizeof json,
             "{\"mode\":\"%s\",\"pill\":\"%s\",\"src\":\"%s\",\"next\":\"%s\",\"clock\":\"%s\","
             "\"left\":%d,\"schedule\":\"%s\",\"remind\":%u,\"timeout\":%u,\"sound\":%d,"
             "\"rssi\":%d,\"uptime\":%lu,\"fw\":\"" FW_VERSION "\"}",
             MODE_NAME[mode], pillLabel, pillSrc, next, clock, left, scheduleText,
             remindMin, timeoutMin, soundOn, WiFi.RSSI(), (unsigned long)(now / 1000));
    mqtt.publish(T_STATE, json, true);
    stateDirty = false;
    lastStateAt = now;
}

// ============================== 9. ЛОГИКА ПРИЁМА ===========================
// Начать приём. remindMs / missMs — через сколько напоминание и пропуск.
void startAlert(const char *label, const char *src, uint32_t remindMs, uint32_t missMs)
{
    if (mode == ALERT)
        return; // один приём за раз
    strlcpy(pillLabel, label, sizeof pillLabel);
    strlcpy(pillSrc, src, sizeof pillSrc);
    struct tm t;
    pillDate[0] = '\0'; // "" = нет NTP, сервер подставит свою дату
    if (nowTm(t))
        strftime(pillDate, sizeof pillDate, "%Y-%m-%d", &t);
    mode = ALERT;
    alertStart = nowMs;
    remindAt = nowMs + remindMs;
    remindDue = remindMs < missMs;
    missedAfter = missMs;
    sendEvent("due");
    playMelody(MEL_DUE);
    stateDirty = true;
    Serial.printf("[PILL] time to take pill %s (%s)\n", pillLabel, pillSrc);
}

void startScheduledAlert(const char *label, const char *src)
{
    startAlert(label, src, remindMin * 60000UL, timeoutMin * 60000UL);
}

enum Result : uint8_t
{
    TAKEN,
    MISSED_PILL,
    SKIPPED
};

// Завершить приём: принял / пропустил / пропустил намеренно.
void finishAlert(Result r, const char *via = "box")
{
    static const char *const NAME[] = {"taken", "missed", "skipped"};
    int delaySec = (nowMs - alertStart) / 1000;
    sendEvent(NAME[r], delaySec, via);
    mode = r == MISSED_PILL ? MISSED : IDLE;
    playMelody(r == TAKEN ? MEL_TAKEN : r == MISSED_PILL ? MEL_MISSED
                                                         : MEL_REMIND);
    stateDirty = true;
    Serial.printf("[PILL] pill %s %s after %d s (%s)\n", pillLabel, NAME[r], delaySec, via);
}

// «Remind in 10 min»: до пропуска снова ровно SNOOZE_MS от момента нажатия.
void snoozeAlert()
{
    if (mode != ALERT)
        return;
    missedAfter = (nowMs - alertStart) + SNOOZE_MS;
    remindDue = false;
    stateDirty = true;
    Serial.printf("[PILL] snoozed for %lu min\n", (unsigned long)(SNOOZE_MS / 60000UL));
}

// Кнопка BOOT: принял / подтвердил пропуск / нашёл аптечку.
void onButtonPressed()
{
    if (mode == ALERT)
        finishAlert(TAKEN, "button");
    else if (mode == MISSED)
    {
        mode = IDLE;
        stateDirty = true;
    }
    else if (findUntil)
        findUntil = 0;
}

// Напоминание и пропуск проверяются каждый проход; расписание — раз в новую минуту.
void scheduleTask(uint32_t now)
{
    if (mode == ALERT && remindDue && (int32_t)(now - remindAt) >= 0)
    {
        remindDue = false;
        sendEvent("reminder", (now - alertStart) / 1000);
        playMelody(MEL_REMIND);
    }
    if (mode == ALERT && now - alertStart >= missedAfter)
        finishAlert(MISSED_PILL);

    struct tm t;
    if (!nowTm(t))
        return;
    int m = t.tm_hour * 60 + t.tm_min;
    if (m == lastMinute)
        return;
    bool firstCheck = lastMinute < 0;
    lastMinute = m;
    stateDirty = true; // изменились часы / следующая таблетка
    if (firstCheck && t.tm_sec > 5)
        return; // включились посреди минуты: не звенеть поздно

    for (uint8_t i = 0; i < pillCount; i++)
    {
        if (pills[i] != m)
            continue;
        char label[6];
        fmtMinutes(m, label);
        if (mode == ALERT && !strcmp(pillLabel, label))
            break; // уже звенит
        if (mode == ALERT)
            finishAlert(MISSED_PILL); // прошлая таблетка закончилась
        startScheduledAlert(label, "schedule");
        break;
    }
}

// ============================== 10. РАЗБОР КОМАНД С САЙТА ==================
// "08:00, 14:30,21:00" -> минуты по возрастанию. Неверные пункты пропускаются.
void parseSchedule(const char *text)
{
    pillCount = 0;
    const char *p = text;
    while (*p && pillCount < MAX_PILLS)
    {
        int h, mi, n = 0;
        if (sscanf(p, " %d:%d%n", &h, &mi, &n) == 2 && h >= 0 && h < 24 && mi >= 0 && mi < 60)
        {
            uint16_t v = h * 60 + mi;
            bool dup = false;
            for (uint8_t i = 0; i < pillCount; i++)
                dup |= pills[i] == v;
            if (!dup)
                pills[pillCount++] = v;
            p += n;
        }
        const char *comma = strchr(p, ',');
        if (!comma)
            break;
        p = comma + 1;
    }
    for (uint8_t i = 1; i < pillCount; i++) // сортировка вставками (до 8 элементов)
        for (uint8_t j = i; j > 0 && pills[j - 1] > pills[j]; j--)
        {
            uint16_t tmp = pills[j];
            pills[j] = pills[j - 1];
            pills[j - 1] = tmp;
        }

    scheduleText[0] = '\0';
    for (uint8_t i = 0; i < pillCount; i++)
    {
        char hm[6];
        fmtMinutes(pills[i], hm);
        if (i)
            strlcat(scheduleText, ",", sizeof scheduleText);
        strlcat(scheduleText, hm, sizeof scheduleText);
    }
    stateDirty = true;
    Serial.printf("[SCHEDULE] %u pills: %s\n", pillCount, scheduleText);
}

// "remind=10;timeout=30;sound=1"
void parseConfig(const char *text)
{
    const char *p;
    if ((p = strstr(text, "remind=")))
        remindMin = constrain(atoi(p + 7), 1, 120);
    if ((p = strstr(text, "timeout=")))
        timeoutMin = constrain(atoi(p + 8), 1, 180);
    if ((p = strstr(text, "sound=")))
        soundOn = atoi(p + 6) != 0;
    if (!soundOn)
    {
        melody = nullptr;
        ledcWriteTone(BUZZER_CH, 0);
    }
    stateDirty = true;
    Serial.printf("[CONFIG] remind=%u min, timeout=%u min, sound=%d\n", remindMin, timeoutMin, soundOn);
}

void handleCommand(const char *cmd)
{
    char label[6] = "test";
    struct tm t;
    if (nowTm(t))
        fmtMinutes(t.tm_hour * 60 + t.tm_min, label);

    if (!strcmp(cmd, "test"))
        startScheduledAlert(label, "remote"); // приём прямо сейчас
    else if (!strcmp(cmd, "demo"))
        startAlert(label, "demo", DEMO_REMIND_MS, DEMO_MISS_MS);
    else if (!strcmp(cmd, "taken"))
    {
        if (mode == ALERT)
            finishAlert(TAKEN, "remote");
        else if (mode == MISSED)
        { // принял поздно
            mode = IDLE;
            sendEvent("taken", (nowMs - alertStart) / 1000, "remote");
            playMelody(MEL_TAKEN);
            stateDirty = true;
        }
    }
    else if (!strcmp(cmd, "snooze"))
        snoozeAlert();
    else if (!strcmp(cmd, "skip"))
    {
        if (mode == ALERT)
            finishAlert(SKIPPED, "remote");
    }
    else if (!strcmp(cmd, "find"))
    {
        findUntil = nowMs + 10000;
        playMelody(MEL_FIND);
    }
    else if (!strcmp(cmd, "sync"))
        stateDirty = true;
    else
        Serial.printf("[CMD] unknown \"%s\"\n", cmd);
}

// ============================== 11. MQTT: подключение ======================
void onMqttMessage(char *topic, byte *payload, unsigned int len)
{
    char msg[96];
    len = min(len, (unsigned int)sizeof msg - 1);
    memcpy(msg, payload, len);
    msg[len] = '\0';
    for (char *c = msg; *c; c++)
        *c = tolower((unsigned char)*c);
    Serial.printf("[MQTT] %s <- %s\n", topic, msg);

    if (!strcmp(topic, T_CMD))
        handleCommand(msg);
    else if (!strcmp(topic, T_SCHEDULE))
        parseSchedule(msg);
    else if (!strcmp(topic, T_CONFIG))
        parseConfig(msg);
}

// Подписки теряются при переподключении, поэтому делаются здесь каждый раз;
// schedule и config retained -> брокер присылает их сразу.
void onMqttConnected()
{
    Serial.println("[MQTT] connected");
    mqtt.publish(T_STATUS, "online", true);
    mqtt.subscribe(T_CMD, 1);
    mqtt.subscribe(T_SCHEDULE, 1);
    mqtt.subscribe(T_CONFIG, 1);
    stateDirty = true;
}

// Переподключение без блокировки, пауза растёт 1 с -> 30 с.
void mqttTask(uint32_t now)
{
    if (mqtt.connected())
    {
        mqtt.loop();
        return;
    }
    if (WiFi.status() != WL_CONNECTED || now - mqttLastTry < mqttBackoff)
        return;

    mqttLastTry = now;
    if (mqtt.connect(clientId, MQTT_USER, MQTT_PASS, T_STATUS, 1, true, "offline"))
    {
        mqttBackoff = 1000;
        onMqttConnected();
    }
    else
    {
        mqttBackoff = mqttBackoff ? min<uint32_t>(mqttBackoff * 2, 30000) : 1000;
        Serial.printf("[MQTT] failed rc=%d, retry in %lus\n", mqtt.state(), (unsigned long)mqttBackoff / 1000);
    }
}

// ============================== 12. WI-FI ==================================
void onWiFiEvent(WiFiEvent_t event)
{
    if (event == ARDUINO_EVENT_WIFI_STA_GOT_IP)
        Serial.printf("[WiFi] connected, IP %s\n", WiFi.localIP().toString().c_str());
    else if (event == ARDUINO_EVENT_WIFI_STA_DISCONNECTED)
        Serial.println("[WiFi] disconnected, auto-reconnecting...");
}

// ============================== 13. КНОПКА =================================
// Прерывание только запоминает «было нажатие» (1 строка, безопасно в ISR).
void IRAM_ATTR onButtonEdge() { btnLatch = true; }

// Антидребезг без delay(): нажатие принимается после 30 мс стабильного уровня.
// Если loop() был занят (например, connect() ждал брокер), короткое нажатие
// могло начаться и закончиться за это время — его ловит флаг из прерывания.
void buttonTask(uint32_t now)
{
    static bool down = false, lastRaw = false;
    static uint32_t changedAt = 0, lastCall = 0;

    bool wasBusy = now - lastCall > 50;
    lastCall = now;
    bool latched = btnLatch;
    btnLatch = false;

    bool raw = digitalRead(PIN_BUTTON) == LOW; // подтяжка вверх: нажато = LOW
    if (raw != lastRaw)
    {
        lastRaw = raw;
        changedAt = now;
    }
    if (raw != down && now - changedAt >= DEBOUNCE_MS)
    {
        down = raw;
        if (down)
            onButtonPressed();
    }
    else if (latched && wasBusy && !raw && !down)
    {
        onButtonPressed();
    }
}

// ============================== 14. СТРОКА СТАТУСА =========================
// Экран не нужен: короткая строка в Serial, только когда она изменилась.
void consoleTask(uint32_t now)
{
    static uint32_t last = 0;
    if (now - last < 1000)
        return;
    last = now;

    char line[40], clock[6] = "--:--", next[6] = "--:--";
    struct tm t;
    bool synced = nowTm(t);
    if (synced)
    {
        int m = t.tm_hour * 60 + t.tm_min;
        fmtMinutes(m, clock);
        int n = nextPill(m);
        if (n >= 0)
            fmtMinutes(n, next);
    }
    const char *net = mqtt.connected() ? "ONLINE" : (WiFi.isConnected() ? "NO MQTT" : "NO WIFI");
    if (mode == ALERT)
        snprintf(line, sizeof line, "%s %s TAKE PILL %s", clock, net, pillLabel);
    else if (mode == MISSED)
        snprintf(line, sizeof line, "%s %s MISSED %s", clock, net, pillLabel);
    else
        snprintf(line, sizeof line, "%s %s next %s", clock, net, synced ? next : "sync...");
    if (strcmp(line, statusShown))
    {
        strlcpy(statusShown, line, sizeof statusShown);
        Serial.printf("[STATUS] %s\n", line);
    }
}

// ============================== 15. SETUP / LOOP ===========================
void setup()
{
    Serial.begin(115200);
    Serial.println("\n=== Smart Pill Box fw " FW_VERSION " ===");

    pinMode(PIN_LED_RED, OUTPUT);
    pinMode(PIN_LED_GREEN, OUTPUT);
    pinMode(PIN_BUTTON, INPUT_PULLUP); // BOOT: доп. детали не нужны
    attachInterrupt(digitalPinToInterrupt(PIN_BUTTON), onButtonEdge, FALLING);
    ledcSetup(BUZZER_CH, 2000, 8); // ШИМ для зуммера
    ledcAttachPin(PIN_BUZZER, BUZZER_CH);

    WiFi.onEvent(onWiFiEvent);
    WiFi.mode(WIFI_STA);
    WiFi.setAutoReconnect(true);
    WiFi.begin(WIFI_SSID, WIFI_PASS); // возвращается сразу
    configTzTime(TZ_INFO, "pool.ntp.org", "time.google.com");

    // Последние 3 байта MAC уникальны для каждой платы -> нет конфликта client id на общем брокере
    snprintf(clientId, sizeof clientId, "pillbox-%06lx", (unsigned long)((ESP.getEfuseMac() >> 24) & 0xFFFFFF));
    mqtt.setServer(MQTT_HOST, MQTT_PORT);
    mqtt.setCallback(onMqttMessage);
    mqtt.setBufferSize(512);
    mqtt.setKeepAlive(30);
    mqtt.setSocketTimeout(3);
}

void loop()
{
    uint32_t now = nowMs = millis(); // одно «сейчас» для всех задач
    buttonTask(now);
    mqttTask(now);
    scheduleTask(now);
    indicatorTask(now);
    melodyTask(now);
    eventTask();
    stateTask(now);
    consoleTask(now);
}
