#include <WiFi.h>
#include <PubSubClient.h>
#include <Wire.h>
#include <Adafruit_SSD1306.h>
#include <DHTesp.h>
#include <esp_task_wdt.h>
#include<ESP32Servo.h>
#define AIO_USER "Amulyareddy_20"
#define AIO_KEY  "PASTE_KEY"

struct Vitals { int hr, spo2, ecg; };
struct Env { float temp, hum; };
const char *netState = "LOGGING OFFLINE";
QueueHandle_t rateQ;
volatile int manualSec = 30;
volatile bool rateAuto = true;
volatile int bedTarget = 10;
volatile bool bedAuto = true;
volatile int doseTarget = 0, doseNow = 0;
volatile bool confirmed = false;
QueueHandle_t vitalsQ, envQ;
SemaphoreHandle_t newData, serialLock;
Adafruit_SSD1306 oled(128, 64, &Wire, -1);
DHTesp dht;
WiFiClient net;
PubSubClient mqtt(net);

bool abnormal(const Vitals &v) { return v.hr < 50 || v.hr > 120 || v.spo2 < 92; }
void sensorTask(void *) {
  esp_task_wdt_add(NULL);
  for (;;) {
    Vitals v;
    v.hr = map(analogRead(34), 0, 4095, 40, 180);
    v.spo2 = map(analogRead(35), 0, 4095, 80, 100);
    v.ecg = analogRead(32);
    xQueueOverwrite(vitalsQ, &v);
    xSemaphoreGive(newData);
    int interval = rateAuto ? (abnormal(v) ? 5 : 30) : manualSec;
    Serial.printf("Sampling every %d s\n", interval);
    int x;
    for (int s = 0; s < interval; s++) {
      esp_task_wdt_reset();
      if (xQueueReceive(rateQ, &x, pdMS_TO_TICKS(1000))) break;
    }
  }
}

void envTask(void *) {
  for (;;) {
    TempAndHumidity t = dht.getTempAndHumidity();
    if (dht.getStatus() == DHTesp::ERROR_NONE) {
      Env e = { t.temperature, t.humidity };
      xQueueOverwrite(envQ, &e);
    }
    vTaskDelay(pdMS_TO_TICKS(2000));
  }
}

void alertTask(void *) {
  esp_task_wdt_add(NULL);
  Vitals v;
  for (;;) {
    if (xSemaphoreTake(newData, pdMS_TO_TICKS(1000)) && xQueuePeek(vitalsQ, &v, 0)) {
      bool bad = abnormal(v);
      digitalWrite(26, bad);
      if (bad) tone(25, 1000, 200);
    }
    esp_task_wdt_reset();
  }
}

void displayTask(void *) {
  esp_task_wdt_add(NULL);
  Vitals v = {}; Env e = {};
  for (;;) {
    xQueuePeek(vitalsQ, &v, 0);
    xQueuePeek(envQ, &e, 0);
    oled.clearDisplay();
    oled.setCursor(0, 0);
    oled.printf("HR: %d bpm\nSpO2: %d %%\nECG: %d\nRoom: %.1f C\nHum: %.0f %%\n%s",
                v.hr, v.spo2, v.ecg, e.temp, e.hum, abnormal(v) ? "ALERT!" : "Normal");
    oled.printf("\n%s",netState);
    oled.printf("\nD:%d %s", doseNow, doseNow > 80 ? "CRITICAL" : doseNow > 50 ? "WARNING" : "NORMAL");
    oled.display();
    esp_task_wdt_reset();
    vTaskDelay(pdMS_TO_TICKS(500));
  }
}
void onMessage(char *topic, byte *data, unsigned int len) {
  String t = topic, s;
  for (unsigned int i = 0; i < len; i++) s += (char)data[i];
  int n = s.toInt();
  if (t.endsWith("/dose")) {
  doseTarget = constrain(n, 0, 100);
  confirmed = false;
  Serial.printf("Dose requested: %d\n", doseTarget);
  if (doseTarget > 80) Serial.println("Type c to confirm");
}
  if (t.endsWith("/sampling")) {
    n = constrain(n, 5, 60);
    manualSec = n;
    rateAuto = false;
    xQueueOverwrite(rateQ, &n);
    Serial.printf("Slider set: %d s\n", n);
  }
  if (t.endsWith("/bed-angle")) {
    bedTarget = constrain(n, 0, 90);
    bedAuto = false;
    Serial.printf("Bed set: %d deg\n", bedTarget);
  }
}
void bedTask(void *) {
  Servo bed; bed.attach(13);
  Vitals v = {}; int angle = 10;
  for (;;) {
    xQueuePeek(vitalsQ, &v, 0);
    int goal = (bedAuto && v.hr && abnormal(v)) ? 45 : bedTarget;
    if (angle < goal) angle++;
    else if (angle > goal) angle--;
    bed.write(angle);
    vTaskDelay(pdMS_TO_TICKS(30));
  }
}
void doseTask(void *) {
  Vitals v = {}; bool was = false; int tick = 0;
  for (;;) {
    int target = (doseTarget > 80 && !confirmed) ? 80 : doseTarget;
    if (doseNow < target) { if (tick % 2 == 0) doseNow++; }  // slow increase
    else doseNow = target;
    bool critical = doseNow > 80;
    if (critical) {
      digitalWrite(26, tick % 2);
      if (tick % 10 == 0) tone(25, 1500, 200);
    } else if (was && xQueuePeek(vitalsQ, &v, 0)) {
      digitalWrite(26, abnormal(v));
    }
    was = critical;
    tick++;
    vTaskDelay(pdMS_TO_TICKS(100));
  }
}

void mqttTask(void *) {
  WiFi.begin("Wokwi-GUEST", "", 6);
  mqtt.setServer("io.adafruit.com", 1883);
  mqtt.setCallback(onMessage);
  QueueHandle_t buffer = xQueueCreate(20, sizeof(Vitals));
  Vitals v, old; Env e = {};
  long hrSum = 0; int count = 0; bool wasBad = false;
  bool cutWifi = false, cutMqtt = false;
  uint32_t nextTry = 10000, wait = 1000, nextSend = 0;
  String base = String(AIO_USER) + "/feeds/";
  auto send = [&](const char *feed, float value) {
    return mqtt.publish((base + feed).c_str(), String(value, 1).c_str());
  };
  for (;;) {
    char c = Serial.read();     
    if (c == 'c') { confirmed = true; Serial.println("Confirmed"); }
    if (c >= '1' && c <= '3') { bedTarget = c == '1' ? 10 : c == '2' ? 45 : 90; bedAuto = false; }
    if (c == 'a') bedAuto = true;          // test commands
    if (c == 'w') { cutWifi = !cutWifi; if (cutWifi) WiFi.disconnect(); nextTry = millis(); }
    if (c == 'm') { cutMqtt = !cutMqtt; if (cutMqtt) mqtt.disconnect(); nextTry = millis(); }
    bool wifiOk = !cutWifi && WiFi.status() == WL_CONNECTED;
    if (millis() >= nextTry && !(wifiOk && mqtt.connected())) {
      if (!wifiOk && !cutWifi) WiFi.begin("Wokwi-GUEST", "", 6);
      if (wifiOk && !cutMqtt) {
        String id = "esp32-" + String(esp_random(), HEX);
        mqtt.connect(id.c_str(), AIO_USER, AIO_KEY);
        mqtt.subscribe((base+ "sampling").c_str());
        mqtt.subscribe((base+ "bed-angle").c_str());
        mqtt.subscribe((base+ "dose").c_str());

      }
      Serial.printf("Retry, next in %u s\n", wait / 1000);
      nextTry = millis() + wait;
      wait = min(wait * 2, (uint32_t)32000);   // exponential backoff
    }
    bool online = wifiOk && mqtt.connected();
    if (online) { wait = 1000; mqtt.loop(); }
    netState = !online ? "LOGGING OFFLINE"
             : uxQueueMessagesWaiting(buffer) ? "DEGRADED" : "ONLINE";

    if (millis() >= nextSend && xQueuePeek(vitalsQ, &v, 0)) {
      nextSend = millis() + 15000;
      xQueuePeek(envQ, &e, 0);
      if (!online) {
        tone(25, wifiOk ? 700 : 400, 600);     // MQTT or Wi-Fi failure
        if (!uxQueueSpacesAvailable(buffer)) xQueueReceive(buffer, &old, 0);
        xQueueSend(buffer, &v, 0);
        Serial.printf("Offline, saved %d\n", uxQueueMessagesWaiting(buffer));
      } else {
        if (xQueuePeek(buffer, &old, 0) && send("heart-rate", old.hr)) {
          xQueueReceive(buffer, &old, 0);
          Serial.printf("Synced old HR %d\n", old.hr);
        }
        send("heart-rate", v.hr);
        send("spo2", v.spo2);
        send("body-temp", 36.5 + random(0, 8) / 10.0);
        send("room-temp", e.temp);
        send("oxygen-level", 20.9);
        send("aqi", random(40, 61));
        bool bad = abnormal(v);
        if (bad != wasBad) {
          String msg = bad ? "ALERT: HR " + String(v.hr) + ", SpO2 " + String(v.spo2)
                           : String("Vitals back to normal");
          if (mqtt.publish((base + "alerts").c_str(), msg.c_str())) wasBad = bad;
        }
        hrSum += v.hr;
        if (++count == 4) {mqtt.publish((base + "alerts").c_str(), ("Average HR: " + String(hrSum / 4)).c_str()); }
        xSemaphoreTake(serialLock, portMAX_DELAY);
        Serial.println("Sent to dashboard");
        xSemaphoreGive(serialLock);
      }
    }
    vTaskDelay(pdMS_TO_TICKS(1000));
  }
}
void setup() {
  Serial.begin(115200);
  pinMode(25, OUTPUT);
  pinMode(26, OUTPUT);
  dht.setup(15, DHTesp::DHT22);
  oled.begin(SSD1306_SWITCHCAPVCC, 0x3C);
  oled.setTextColor(SSD1306_WHITE);
  vitalsQ = xQueueCreate(1, sizeof(Vitals));
  envQ = xQueueCreate(1, sizeof(Env));
  newData = xSemaphoreCreateBinary();
  serialLock = xSemaphoreCreateMutex();
  rateQ=xQueueCreate(1,sizeof(int));
  xTaskCreate(doseTask, "dose", 3072, NULL, 2, NULL);
  xTaskCreate(bedTask, "bed", 4096, NULL, 2, NULL);
  xTaskCreate(alertTask, "alert", 3072, NULL, 4, NULL);
  xTaskCreate(sensorTask, "sensor", 3072, NULL, 3, NULL);
  xTaskCreate(envTask, "env", 3072, NULL, 2, NULL);
  xTaskCreate(mqttTask, "mqtt", 6144, NULL, 2, NULL);
  xTaskCreate(displayTask, "display", 4096, NULL, 1, NULL);
}

void loop() { vTaskDelete(NULL); }
