'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');

const { Backoff } = require('../src/backoff');
const { OfflineBuffer } = require('../src/buffer');
const { MqttBroker } = require('../src/broker');
const { SensorNode } = require('../src/sensor');
const { TelemetrySubscriber } = require('../src/subscriber');
const {
  MqttFrameParser,
  encodeConnack,
  encodeConnect,
  encodePuback,
  encodePublish,
  encodeSubscribe,
  topicMatches,
} = require('../src/mqtt-protocol');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(fn, timeoutMs = 6000, pollMs = 30) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fn()) return true;
    await sleep(pollMs);
  }
  return false;
}

function makeTempDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'iot-mqtt-test-'));
}

test('Backoff grows exponentially, caps at maxDelayMs, and resets', () => {
  const b = new Backoff({
    initialDelayMs: 100,
    maxDelayMs: 350,
    factor: 2,
    jitterRatio: 0,
  });

  assert.equal(b.nextDelayMs(), 100);
  assert.equal(b.nextDelayMs(), 200);
  assert.equal(b.nextDelayMs(), 350);
  assert.equal(b.nextDelayMs(), 350);

  b.reset();
  assert.equal(b.nextDelayMs(), 100);
});

test('Backoff jitter stays within configured bounds', () => {
  const b = new Backoff({
    initialDelayMs: 1000,
    maxDelayMs: 5000,
    factor: 2,
    jitterRatio: 0.2,
    randomFn: () => 1.0,
  });
  assert.equal(b.nextDelayMs(), 1200);

  const bLow = new Backoff({
    initialDelayMs: 1000,
    maxDelayMs: 5000,
    factor: 2,
    jitterRatio: 0.2,
    randomFn: () => 0.0,
  });
  assert.equal(bLow.nextDelayMs(), 800);
});

test('OfflineBuffer enforces FIFO, drop-oldest capacity, and disk persistence', () => {
  const dir = makeTempDir();
  const filePath = path.join(dir, 'buf.jsonl');

  try {
    const buf = new OfflineBuffer({ maxSize: 3, persistPath: filePath });
    assert.equal(buf.push({ seq: 1, buffered: false }).dropped, null);
    assert.equal(buf.push({ seq: 2, buffered: false }).dropped, null);
    assert.equal(buf.push({ seq: 3, buffered: false }).dropped, null);

    // 4th item evicts seq 1 (drop-oldest)
    const result = buf.push({ seq: 4, buffered: false });
    assert.equal(result.dropped.seq, 1);
    assert.equal(buf.droppedCount, 1);
    assert.equal(buf.size, 3);
    buf.markAllBuffered();

    // Reload from disk into a fresh instance
    const reloaded = new OfflineBuffer({ maxSize: 3, persistPath: filePath });
    assert.equal(reloaded.size, 3);
    assert.equal(reloaded.peek().seq, 2);
    assert.equal(reloaded.peek().buffered, true);
    assert.equal(reloaded.shift().seq, 2);
    assert.equal(reloaded.shift().seq, 3);
    assert.equal(reloaded.shift().seq, 4);
    assert.equal(reloaded.isEmpty(), true);

    // Survive truncated trailing JSON line (power loss simulation)
    fs.writeFileSync(filePath, '{"seq":10}\n{"seq":11\n', 'utf8');
    const recovered = new OfflineBuffer({ maxSize: 3, persistPath: filePath });
    assert.equal(recovered.size, 1);
    assert.equal(recovered.peek().seq, 10);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('MQTT frame parser handles fragmented and coalesced TCP packets', () => {
  const connectPkt = encodeConnect({ clientId: 'dev-1', keepAlive: 20 });
  const pubPkt = encodePublish({
    topic: 'iot/dev-1/telemetry',
    payload: JSON.stringify({ seq: 7, tempC: 24.1 }),
    qos: 1,
    dup: true,
    packetId: 42,
  });
  const subPkt = encodeSubscribe({
    packetId: 9,
    subscriptions: [{ topic: 'iot/+/telemetry', qos: 1 }],
  });

  const combined = Buffer.concat([connectPkt, pubPkt, subPkt]);
  const parser = new MqttFrameParser();
  const parsed = [];

  // Feed 3 bytes at a time to simulate severe TCP fragmentation
  for (let i = 0; i < combined.length; i += 3) {
    parsed.push(...parser.push(combined.subarray(i, i + 3)));
  }

  assert.equal(parsed.length, 3);
  assert.equal(parsed[0].type, 'CONNECT');
  assert.equal(parsed[0].clientId, 'dev-1');
  assert.equal(parsed[1].type, 'PUBLISH');
  assert.equal(parsed[1].qos, 1);
  assert.equal(parsed[1].dup, true);
  assert.equal(parsed[1].packetId, 42);
  assert.deepEqual(JSON.parse(parsed[1].payload.toString('utf8')), { seq: 7, tempC: 24.1 });
  assert.equal(parsed[2].type, 'SUBSCRIBE');
  assert.equal(parsed[2].subscriptions[0].topic, 'iot/+/telemetry');

  assert.equal(topicMatches('iot/+/telemetry', 'iot/sensor-01/telemetry'), true);
  assert.equal(topicMatches('iot/#', 'iot/a/b/c'), true);
  assert.equal(topicMatches('iot/+/telemetry', 'iot/sensor-01/status'), false);
});

test('End-to-end outage buffers readings offline and flushes all in order on reconnect', async () => {
  const dir = makeTempDir();
  const bufferPath = path.join(dir, 'offline.jsonl');
  const outputPath = path.join(dir, 'received.jsonl');
  const noop = () => {};

  const broker1 = new MqttBroker({ host: '127.0.0.1', port: 0, logger: noop });
  const { port } = await broker1.start();

  const sub = new TelemetrySubscriber({
    host: '127.0.0.1',
    port,
    outputPath,
    backoffOptions: { initialDelayMs: 60, maxDelayMs: 250, factor: 2, jitterRatio: 0 },
    logger: noop,
  });
  const sensor = new SensorNode({
    deviceId: 'test-sensor',
    host: '127.0.0.1',
    port,
    bufferPath,
    backoffOptions: { initialDelayMs: 80, maxDelayMs: 300, factor: 2, jitterRatio: 0 },
    logger: noop,
  });

  let broker2 = null;
  try {
    sub.start();
    assert.equal(await waitFor(() => sub.connected), true);
    await sleep(50);

    sensor.start({ startSampling: false });
    assert.equal(await waitFor(() => sensor.connected), true);

    // Send 2 live readings, letting the first PUBACK complete before the second
    sensor.publishSample();
    assert.equal(await waitFor(() => sensor.stats.acked === 1 && sub.received.length === 1), true);
    sensor.publishSample();
    assert.equal(await waitFor(() => sensor.stats.acked === 2 && sub.received.length === 2), true);

    // Kill broker (simulate outage)
    await broker1.stop();
    assert.equal(await waitFor(() => !sensor.connected), true);

    // Generate 4 offline readings
    for (let i = 0; i < 4; i++) {
      sensor.publishSample();
    }
    assert.equal(sensor.buffer.size, 4);

    // Confirm readings are genuinely persisted on disk
    const persistedLines = fs.readFileSync(bufferPath, 'utf8').trim().split('\n');
    assert.equal(persistedLines.length, 4);

    // Wait long enough for at least one failed reconnect attempt
    await sleep(250);
    assert.ok(sensor.stats.reconnectAttempts >= 1);

    // Restore broker on same port
    broker2 = new MqttBroker({ host: '127.0.0.1', port, logger: noop });
    await broker2.start();

    assert.equal(await waitFor(() => sub.connected && sensor.connected), true);
    assert.equal(await waitFor(() => sensor.buffer.isEmpty() && sub.received.length === 6), true);

    const seqs = sub.received.map((r) => r.seq);
    assert.deepEqual(seqs, [1, 2, 3, 4, 5, 6]);
    assert.deepEqual(
      sub.received.map((r) => r.buffered),
      [false, false, true, true, true, true]
    );
  } finally {
    sensor.stop();
    sub.stop();
    if (broker2) await broker2.stop();
    else await broker1.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Sensor retries with DUP=1 when socket drops before PUBACK arrives', async () => {
  const dir = makeTempDir();
  const bufferPath = path.join(dir, 'retry.jsonl');
  const receivedAttempts = [];
  let connectionIndex = 0;

  const server = net.createServer((socket) => {
    connectionIndex += 1;
    const isFirstConn = connectionIndex === 1;
    const parser = new MqttFrameParser();

    socket.on('data', (chunk) => {
      for (const packet of parser.push(chunk)) {
        if (packet.type === 'CONNECT') {
          socket.write(encodeConnack({ returnCode: 0 }));
        } else if (packet.type === 'PUBLISH') {
          receivedAttempts.push({
            dup: packet.dup,
            payload: JSON.parse(packet.payload.toString('utf8')),
          });
          if (isFirstConn) {
            // Simulate silent network drop right before PUBACK reaches the sensor.
            socket.destroy();
          } else {
            socket.write(encodePuback(packet.packetId));
          }
        }
      }
    });
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();

  const sensor = new SensorNode({
    deviceId: 'dup-sensor',
    host: '127.0.0.1',
    port,
    bufferPath,
    backoffOptions: { initialDelayMs: 60, maxDelayMs: 200, factor: 2, jitterRatio: 0 },
    logger: () => {},
  });

  try {
    sensor.start({ startSampling: false });
    assert.equal(await waitFor(() => sensor.connected), true);

    sensor.publishSample();
    assert.equal(await waitFor(() => sensor.stats.acked === 1), true);

    assert.equal(receivedAttempts.length, 2);
    assert.equal(receivedAttempts[0].dup, false);
    assert.equal(receivedAttempts[0].payload.seq, 1);
    assert.equal(receivedAttempts[1].dup, true);
    assert.equal(receivedAttempts[1].payload.seq, 1);
    assert.equal(receivedAttempts[1].payload.buffered, true);
    assert.equal(sensor.buffer.isEmpty(), true);
  } finally {
    sensor.stop();
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
