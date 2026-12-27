/*
 * ESP32 Reliable WiFi + MQTT Telemetry Sketch
 *
 * Implements the exact same reliability pattern as the Node.js reference build:
 *   1. Publishes JSON temperature/humidity readings over WiFi + MQTT (PubSubClient).
 *   2. Non-blocking exponential backoff reconnect with jitter for WiFi and MQTT.
 *   3. Bounded FIFO ring buffer in RAM with drop-oldest overflow while offline.
 *   4. Flushes buffered readings in order once MQTT reconnects.
 *
 * Dependencies (install via Arduino Library Manager or PlatformIO):
 *   - PubSubClient by Nick O'Leary
 *   - (Optional) DHT sensor library for real sensor hardware; simulated fallback included
 *
 * Note: Provided as hardware target firmware matching src/. In environments
 * without PlatformIO/Arduino CLI or an ESP32 board, run `npm run demo` to
 * execute and verify the identical protocol/buffer/backoff flow locally.
 */

#include <WiFi.h>
#include <PubSubClient.h>

// ---- Configuration (replace with your own credentials/broker) ----
const char* WIFI_SSID     = "YOUR_WIFI_SSID";
const char* WIFI_PASSWORD = "YOUR_WIFI_PASSWORD";
const char* MQTT_HOST     = "192.168.1.100";
const uint16_t MQTT_PORT  = 1883;
const char* DEVICE_ID     = "esp32-sensor-01";
const char* MQTT_TOPIC    = "iot/esp32-sensor-01/telemetry";

const unsigned long SAMPLE_INTERVAL_MS    = 2000;
const unsigned long INITIAL_BACKOFF_MS    = 500;
const unsigned long MAX_BACKOFF_MS        = 30000;
const size_t RING_BUFFER_CAPACITY         = 64;

// ---- Reading struct & bounded FIFO ring buffer ----
struct Reading {
  uint32_t seq;
  unsigned long uptimeMs;
  float tempC;
  float humidityPct;
  bool buffered;
};

Reading ringBuffer[RING_BUFFER_CAPACITY];
size_t bufHead = 0;   // oldest item index
size_t bufTail = 0;   // next write index
size_t bufCount = 0;
uint32_t droppedCount = 0;

void bufferPush(const Reading& r) {
  if (bufCount == RING_BUFFER_CAPACITY) {
    // Drop-oldest policy: keep freshest readings for live monitoring.
    bufHead = (bufHead + 1) % RING_BUFFER_CAPACITY;
    bufCount--;
    droppedCount++;
  }
  ringBuffer[bufTail] = r;
  bufTail = (bufTail + 1) % RING_BUFFER_CAPACITY;
  bufCount++;
}

bool bufferPeek(Reading& out) {
  if (bufCount == 0) return false;
  out = ringBuffer[bufHead];
  return true;
}

void bufferPop() {
  if (bufCount == 0) return;
  bufHead = (bufHead + 1) % RING_BUFFER_CAPACITY;
  bufCount--;
}

// ---- Network & backoff state ----
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);

unsigned long lastSampleMs = 0;
unsigned long nextReconnectMs = 0;
uint8_t backoffAttempt = 0;
uint32_t nextSeq = 1;

unsigned long computeBackoffMs() {
  unsigned long expDelay = INITIAL_BACKOFF_MS << min<uint8_t>(backoffAttempt, 6);
  if (expDelay > MAX_BACKOFF_MS) expDelay = MAX_BACKOFF_MS;
  backoffAttempt++;
  // Add +/-20% jitter so multiple devices do not hammer the broker together.
  long spread = expDelay / 5;
  long jitter = random(-spread, spread + 1);
  long result = (long)expDelay + jitter;
  return (result > 0) ? (unsigned long)result : 0;
}

void resetBackoff() {
  backoffAttempt = 0;
  nextReconnectMs = 0;
}

Reading sampleSensor() {
  Reading r;
  r.seq = nextSeq++;
  r.uptimeMs = millis();
  // Replace with DHT22/BME280 reads on physical hardware.
  r.tempC = 23.5f + sinf(r.seq / 3.0f) * 1.4f;
  r.humidityPct = 54.0f + cosf(r.seq / 4.0f) * 4.2f;
  r.buffered = false;
  return r;
}

bool publishReading(const Reading& r) {
  char payload[192];
  snprintf(
    payload,
    sizeof(payload),
    "{\"deviceId\":\"%s\",\"seq\":%lu,\"uptimeMs\":%lu,\"tempC\":%.2f,\"humidityPct\":%.1f,\"buffered\":%s}",
    DEVICE_ID,
    (unsigned long)r.seq,
    r.uptimeMs,
    r.tempC,
    r.humidityPct,
    r.buffered ? "true" : "false"
  );
  return mqtt.publish(MQTT_TOPIC, payload, false);
}

void maintainConnectivity() {
  unsigned long now = millis();
  if (now < nextReconnectMs) return;

  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("[WIFI] Disconnected; attempting reconnect...");
    WiFi.disconnect();
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
    unsigned long waitMs = computeBackoffMs();
    nextReconnectMs = now + waitMs;
    Serial.printf("[WIFI] Next attempt in %lu ms\n", waitMs);
    return;
  }

  if (!mqtt.connected()) {
    Serial.printf("[MQTT] Connecting to %s:%u...\n", MQTT_HOST, MQTT_PORT);
    if (mqtt.connect(DEVICE_ID)) {
      Serial.printf("[MQTT] Connected! Buffered readings pending: %u\n", (unsigned)bufCount);
      resetBackoff();
    } else {
      unsigned long waitMs = computeBackoffMs();
      nextReconnectMs = now + waitMs;
      Serial.printf("[MQTT] Failed (rc=%d). Retry in %lu ms\n", mqtt.state(), waitMs);
    }
  }
}

void flushBuffer() {
  // Flush oldest readings first (FIFO) whenever MQTT is connected.
  while (mqtt.connected() && bufCount > 0) {
    Reading head;
    if (!bufferPeek(head)) break;
    if (publishReading(head)) {
      Serial.printf("[MQTT] Flushed seq=%lu (remaining=%u)\n",
                    (unsigned long)head.seq, (unsigned)(bufCount - 1));
      bufferPop();
    } else {
      Serial.printf("[MQTT] Flush failed at seq=%lu; keeping in buffer\n",
                    (unsigned long)head.seq);
      break;
    }
  }
}

void setup() {
  Serial.begin(115200);
  randomSeed(micros());
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(256);
  Serial.println("ESP32 reliable MQTT telemetry node booted.");
}

void loop() {
  if (WiFi.status() == WL_CONNECTED && mqtt.connected()) {
    mqtt.loop();
    flushBuffer();
  } else {
    maintainConnectivity();
  }

  unsigned long now = millis();
  if (now - lastSampleMs >= SAMPLE_INTERVAL_MS) {
    lastSampleMs = now;
    Reading r = sampleSensor();

    if (WiFi.status() == WL_CONNECTED && mqtt.connected() && bufCount == 0) {
      if (publishReading(r)) {
        Serial.printf("[MQTT] Published live seq=%lu temp=%.2fC\n",
                      (unsigned long)r.seq, r.tempC);
      } else {
        r.buffered = true;
        bufferPush(r);
        Serial.printf("[BUF] Publish failed; buffered seq=%lu (count=%u)\n",
                      (unsigned long)r.seq, (unsigned)bufCount);
      }
    } else {
      r.buffered = true;
      bufferPush(r);
      Serial.printf("[BUF] Offline; buffered seq=%lu (count=%u, dropped=%lu)\n",
                    (unsigned long)r.seq, (unsigned)bufCount, (unsigned long)droppedCount);
    }
  }
}
