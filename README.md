# Reliable IoT Telemetry Over MQTT

A minimal, zero-dependency Embedded Systems & IoT build demonstrating reliable sensor telemetry over **MQTT 3.1.1 (QoS 1)** when the network is unreliable.

## Requirements Checklist

- **Data published over WiFi or MQTT**: Real MQTT 3.1.1 binary protocol over TCP (`CONNECT`, `CONNACK`, `PUBLISH` QoS 1, `PUBACK`, `SUBSCRIBE`, `SUBACK`, `PINGREQ`/`PINGRESP`, `DISCONNECT`). Matching ESP32 WiFi + MQTT sketch included in [`firmware/esp32_mqtt_buffered.ino`](firmware/esp32_mqtt_buffered.ino).
- **Reconnect logic that works**: Exponential backoff with jitter (`initialDelayMs` → `maxDelayMs`), automatically reset on a successful `CONNACK`.
- **Readings buffered while offline**: Bounded FIFO queue persisted atomically to disk (`JSONL`) so readings survive disconnects and restarts. Items are removed only after `PUBACK`.
- **Evidence of data arriving**: Verified logs and captured payloads committed in [`evidence/`](evidence/).

## Architecture

```mermaid
flowchart LR
    Sensor["Sensor Node<br/>(src/sensor.js)"] -->|"Enqueue"| Buffer["Offline FIFO Buffer<br/>(data/*.jsonl)"]
    Buffer -->|"MQTT 3.1.1 PUBLISH (QoS 1)<br/>+ Exponential Backoff"| Broker["Local MQTT Broker<br/>(src/broker.js)"]
    Broker -->|"PUBACK"| Buffer
    Broker -->|"Forward PUBLISH"| Sub["Telemetry Subscriber<br/>(src/subscriber.js)"]
    Sub -->|"Dedupe by (deviceId, seq)"| Evidence["evidence/received_readings.jsonl"]
```

## Quick Start (Zero Dependencies)

Requires **Node.js 18+**. No `npm install` needed.

### 1. Run the automated end-to-end demo

```bash
npm run demo
```

This runs all 4 phases on a localhost ephemeral port and regenerates [`evidence/`](evidence/):
1. **Live publish**: sends readings `seq=1..4` over MQTT QoS 1 and receives `PUBACK`.
2. **Forced outage**: stops the broker completely, buffers `seq=5..9` offline to disk, and logs exponential backoff reconnect attempts (`ECONNREFUSED`).
3. **Recovery**: restarts the broker on the same port; subscriber and sensor reconnect automatically, and `seq=5..9` flush in strict FIFO order.
4. **Resume live**: sends `seq=10..12` and prints a verification summary checking zero gaps and strict ordering.

### 2. Run the test suite

```bash
npm test
```

Covers:
- Exponential backoff growth, cap, jitter bounds, and reset
- Offline buffer FIFO ordering, `drop-oldest` overflow policy, disk reload, and corrupt-tail recovery
- MQTT 3.1.1 packet framing across fragmented/coalesced TCP chunks and wildcard topic matching
- Full outage → disk buffer → reconnect → ordered flush integration test
- Unacknowledged QoS 1 retry (`DUP=1`) when the socket drops before `PUBACK`

### 3. Run components separately (optional)

Open three terminals:

```bash
# Terminal 1: start broker (default 127.0.0.1:1883)
npm run broker

# Terminal 2: start subscriber
npm run subscriber

# Terminal 3: start sensor node (Ctrl+C Terminal 1 briefly to test offline buffering)
npm run sensor
```

Environment variables: `MQTT_HOST`, `MQTT_PORT`, `MQTT_TOPIC`, `DEVICE_ID`, `SAMPLE_INTERVAL_MS`, `BUFFER_PATH`, `OUTPUT_PATH`.

## Evidence of Data Arriving

Captured from running `npm run demo` on Node.js (`v26.15.1`):

| Metric | Value |
| --- | --- |
| Protocol | `MQTT 3.1.1 (QoS 1)` |
| Total readings generated | `12` (`seq 1..12`) |
| Total `PUBACK` confirmed | `12` |
| Unique readings received by subscriber | `12` |
| Missing sequence numbers | `[]` (0 gaps) |
| Strict FIFO order preserved | `true` |
| Readings buffered during outage & recovered | `[5, 6, 7, 8, 9]` |
| Reconnect attempts during outage | `4` (`[325, 512, 1176, 1822]` ms backoff) |
| Remaining offline buffer after recovery | `0` |
| Overflow drops | `0` |
| Verification result | **`passed: true`** |

Inspect the full artifacts:
- [`evidence/summary.json`](evidence/summary.json) — machine-readable verification result
- [`evidence/demo_log.txt`](evidence/demo_log.txt) — full timestamped transcript showing live, outage, backoff, flush, and recovery
- [`evidence/received_readings.jsonl`](evidence/received_readings.jsonl) — every delivered JSON reading (`"buffered": false` for live, `"buffered": true` for offline-recovered)

## Repository Layout

```text
.
├── src/
│   ├── mqtt-protocol.js   # Minimal MQTT 3.1.1 codec + streaming TCP frame parser
│   ├── broker.js          # Minimal local MQTT 3.1.1 TCP broker
│   ├── buffer.js          # Bounded FIFO offline buffer with atomic JSONL persistence
│   ├── backoff.js         # Exponential backoff with symmetric jitter
│   ├── sensor.js          # Sensor publisher node with ACK-gated draining
│   ├── subscriber.js      # Subscriber with reconnect, deduplication, JSONL logging
│   └── demo.js            # Self-contained outage/recovery demo + evidence writer
├── firmware/
│   └── esp32_mqtt_buffered.ino  # Matching ESP32 WiFi + MQTT Arduino sketch
├── test/
│   └── reliability.test.js      # Node built-in test runner suite (6 tests)
├── evidence/                    # Captured runtime proof of delivery
└── package.json
```

## Design Decisions

1. **Zero external dependencies & real MQTT 3.1.1 wire protocol**
   Implementing the minimal MQTT 3.1.1 subset directly over Node's `net` module keeps the project runnable anywhere with just `node` (no external broker or cloud credentials needed for review) while still exercising genuine TCP framing, QoS 1 `PUBACK`, and `DUP` retry flags.

2. **ACK-gated buffer removal (at-least-once delivery)**
   A reading is appended to `OfflineBuffer` before sending and popped **only** after receiving its matching `PUBACK`. If the connection drops mid-flight, the reading remains at the head and is resent on reconnect with `DUP=1`.

3. **Subscriber deduplication by `(deviceId, seq)`**
   Because QoS 1 guarantees at-least-once (not exactly-once) delivery, the subscriber deduplicates on `${deviceId}:${seq}` so retried packets never corrupt downstream logs.

4. **Bounded buffer with `drop-oldest` overflow**
   Embedded devices have finite RAM/flash. When the buffer reaches `maxSize`, the oldest reading is evicted and `droppedCount` is incremented so the device never runs out of memory and preserves the freshest telemetry.

5. **Atomic disk writes**
   `OfflineBuffer` writes to a `.tmp` file and renames it over the buffer file, preventing partial-write corruption on unexpected crashes. On reload, any truncated trailing JSON line is safely skipped.

6. **Exponential backoff with jitter**
   Reconnect delays double up to `maxDelayMs` with ±jitter to avoid hammering a recovering broker (thundering herd) and reset immediately once `CONNACK` succeeds.

7. **ESP32 hardware target sketch**
   [`firmware/esp32_mqtt_buffered.ino`](firmware/esp32_mqtt_buffered.ino) mirrors the same architecture for ESP32 (`WiFi` + `PubSubClient`, non-blocking backoff, fixed-size RAM ring buffer with `drop-oldest`, FIFO flush on reconnect). It uses `PubSubClient` (QoS 0 publish on ESP32) because Arduino's standard `PubSubClient` library does not implement client-side QoS 1 `PUBACK` waiting; for hardware QoS 1, swap in `AsyncMqttClient` or `esp-mqtt`. Note that the `.ino` sketch has **not** been compiled or flashed in this environment (no ESP32 toolchain/board present).

## Verification Notes

- `npm test` passed (`6/6` tests).
- `npm run demo` passed (`passed: true`, 12/12 readings delivered in strict order with 5 recovered from offline buffer).
- `firmware/esp32_mqtt_buffered.ino` was not compiled/flashed because neither PlatformIO nor Arduino CLI is installed in this environment.
