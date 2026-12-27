'use strict';

/**
 * Self-contained end-to-end demo proving:
 *   1. Live MQTT 3.1.1 QoS 1 publishing
 *   2. Forced network/broker outage
 *   3. Readings persisted to offline FIFO buffer while disconnected
 *   4. Exponential backoff reconnect attempts while broker is unreachable
 *   5. Automatic reconnect, ordered FIFO flush, and zero lost readings
 *
 * Writes evidence artifacts into ./evidence/:
 *   - demo_log.txt
 *   - received_readings.jsonl
 *   - summary.json
 */

const fs = require('node:fs');
const path = require('node:path');
const { MqttBroker } = require('./broker');
const { SensorNode } = require('./sensor');
const { TelemetrySubscriber } = require('./subscriber');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(conditionFn, timeoutMs = 10000, pollMs = 50) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (conditionFn()) return true;
    await sleep(pollMs);
  }
  return false;
}

async function main() {
  const evidenceDir = path.resolve(__dirname, '..', 'evidence');
  const dataDir = path.resolve(__dirname, '..', 'data');
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(dataDir, { recursive: true });

  const logPath = path.join(evidenceDir, 'demo_log.txt');
  const readingsPath = path.join(evidenceDir, 'received_readings.jsonl');
  const summaryPath = path.join(evidenceDir, 'summary.json');
  const bufferPath = path.join(dataDir, 'demo_offline_buffer.jsonl');

  if (fs.existsSync(bufferPath)) fs.unlinkSync(bufferPath);

  const lines = [];
  const log = (msg) => {
    const line = `${new Date().toISOString()} ${msg}`;
    lines.push(line);
    console.log(line);
  };

  log('=== IoT Reliable MQTT Telemetry Demo ===');

  // Bind to an ephemeral localhost port first so the demo never collides with other services.
  const broker = new MqttBroker({ host: '127.0.0.1', port: 0, logger: log });
  const addr = await broker.start();
  const port = addr.port;

  const subscriber = new TelemetrySubscriber({
    host: '127.0.0.1',
    port,
    topic: 'iot/+/telemetry',
    outputPath: readingsPath,
    backoffOptions: { initialDelayMs: 80, maxDelayMs: 250, factor: 2, jitterRatio: 0.1 },
    logger: log,
  });
  subscriber.start();

  const sensor = new SensorNode({
    deviceId: 'sensor-01',
    host: '127.0.0.1',
    port,
    sampleIntervalMs: 350,
    maxBufferSize: 50,
    bufferPath,
    backoffOptions: { initialDelayMs: 300, maxDelayMs: 2000, factor: 2, jitterRatio: 0.15 },
    logger: log,
  });

  await waitFor(() => subscriber.connected, 5000);
  await sleep(100); // Ensure SUBACK is processed before publishing starts.

  // Phase 1: Live publishing
  log('--- PHASE 1: Live MQTT Publishing ---');
  sensor.start({ startSampling: false });
  await waitFor(() => sensor.connected, 5000);
  for (let i = 0; i < 4; i++) {
    sensor.publishSample();
    await sleep(180);
  }
  await waitFor(() => subscriber.received.length >= 4, 5000);

  // Phase 2: Simulate network outage (stop broker completely so reconnects fail with ECONNREFUSED)
  log('--- PHASE 2: Simulating Broker/Network Outage ---');
  await broker.stop();
  await waitFor(() => !sensor.connected, 3000);

  // Generate readings while completely offline (they persist to disk inside bufferPath).
  for (let i = 0; i < 5; i++) {
    sensor.publishSample();
    await sleep(220);
  }
  // Wait a little longer to observe multiple exponential backoff reconnect attempts.
  await sleep(900);

  const queueDepthDuringOutage = sensor.buffer.size;
  log(`[DEMO] Readings queued safely offline before recovery: ${queueDepthDuringOutage}`);

  // Phase 3: Restore broker on the exact same port and wait for auto-reconnect + flush
  log('--- PHASE 3: Restoring Broker & Verifying Recovery ---');
  const recoveredBroker = new MqttBroker({ host: '127.0.0.1', port, logger: log });
  await recoveredBroker.start();

  // Wait for subscriber first so forwarded messages are captured immediately.
  const subRecovered = await waitFor(() => subscriber.connected, 8000);
  const sensorRecovered = await waitFor(() => sensor.connected && sensor.buffer.isEmpty(), 10000);

  // Wait a moment for subscriber to process all flushed readings.
  await waitFor(() => subscriber.received.length >= sensor.stats.generated, 5000);

  // Phase 4: Resume live publishing post-recovery
  log('--- PHASE 4: Post-Recovery Live Publishing ---');
  for (let i = 0; i < 3; i++) {
    sensor.publishSample();
    await sleep(180);
  }
  await waitFor(() => subscriber.received.length >= sensor.stats.generated, 5000);

  // Verify sequence integrity (no gaps, strictly increasing after dedupe)
  const receivedSeqs = subscriber.received.map((r) => r.seq);
  const sortedSeqs = [...receivedSeqs].sort((a, b) => a - b);
  const missingSeqs = [];
  for (let s = 1; s <= sensor.stats.generated; s++) {
    if (!receivedSeqs.includes(s)) missingSeqs.push(s);
  }
  const inStrictOrder = receivedSeqs.every((seq, idx) => idx === 0 || seq > receivedSeqs[idx - 1]);
  const bufferedDelivered = subscriber.received.filter((r) => r.buffered).map((r) => r.seq);

  const summary = {
    generatedAt: new Date().toISOString(),
    deviceId: sensor.deviceId,
    topic: sensor.topic,
    protocol: 'MQTT 3.1.1 (QoS 1)',
    totalGenerated: sensor.stats.generated,
    totalAckedByBroker: sensor.stats.acked,
    totalUniqueReceived: subscriber.received.length,
    duplicatesIgnored: subscriber.duplicateCount,
    missingSeqs,
    inStrictOrder,
    queueDepthDuringOutage,
    bufferedSeqsRecovered: bufferedDelivered,
    droppedOverflow: sensor.stats.droppedOverflow,
    reconnectAttempts: sensor.stats.reconnectAttempts,
    reconnectSuccesses: sensor.stats.reconnectSuccesses,
    backoffDelaysMs: sensor.stats.backoffDelaysMs,
    subscriberRecovered: subRecovered,
    sensorRecovered,
    remainingOfflineBuffer: sensor.buffer.size,
    passed:
      missingSeqs.length === 0 &&
      inStrictOrder &&
      bufferedDelivered.length > 0 &&
      sensor.stats.reconnectSuccesses >= 1 &&
      sensor.buffer.size === 0,
  };

  log('--- VERIFICATION SUMMARY ---');
  log(JSON.stringify(summary, null, 2));

  sensor.stop();
  subscriber.stop();
  await recoveredBroker.stop();

  fs.writeFileSync(logPath, `${lines.join('\n')}\n`, 'utf8');
  fs.writeFileSync(summaryPath, `${JSON.stringify(summary, null, 2)}\n`, 'utf8');

  if (!summary.passed) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error('[DEMO] Fatal error:', err);
  process.exit(1);
});
