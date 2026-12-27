'use strict';

/**
 * Reliable IoT sensor publisher node.
 *
 * Reliability guarantees:
 * 1. Publishes JSON telemetry readings over MQTT 3.1.1 (QoS 1).
 * 2. Uses exponential backoff with jitter to reconnect automatically after drops.
 * 3. Persists readings to a bounded FIFO offline buffer while disconnected
 *    (or while older buffered readings are still draining, preserving order).
 * 4. Removes a reading from the buffer ONLY after receiving its MQTT PUBACK.
 */

const net = require('node:net');
const path = require('node:path');
const { Backoff } = require('./backoff');
const { OfflineBuffer } = require('./buffer');
const {
  MqttFrameParser,
  encodeConnect,
  encodeDisconnect,
  encodePingreq,
  encodePublish,
} = require('./mqtt-protocol');

class SensorNode {
  constructor({
    deviceId = 'sensor-01',
    host = '127.0.0.1',
    port = 1883,
    topic = null,
    sampleIntervalMs = 1000,
    keepAliveSec = 15,
    ackTimeoutMs = 3000,
    maxBufferSize = 500,
    bufferPath = path.join('data', 'offline_buffer.jsonl'),
    backoffOptions = { initialDelayMs: 250, maxDelayMs: 10000, factor: 2, jitterRatio: 0.2 },
    readingGenerator = null,
    logger = console.log,
  } = {}) {
    this.deviceId = deviceId;
    this.host = host;
    this.port = port;
    this.topic = topic || `iot/${deviceId}/telemetry`;
    this.sampleIntervalMs = sampleIntervalMs;
    this.keepAliveSec = keepAliveSec;
    this.ackTimeoutMs = ackTimeoutMs;
    this.logger = logger;

    this.buffer = new OfflineBuffer({ maxSize: maxBufferSize, persistPath: bufferPath });
    this.backoff = new Backoff(backoffOptions);
    this.readingGenerator = readingGenerator || ((seq) => this._defaultReading(seq));

    this.socket = null;
    this.connected = false;
    this.stopped = false;
    this.samplingActive = false;

    this.sampleTimer = null;
    this.reconnectTimer = null;
    this.pingTimer = null;
    this.ackTimer = null;

    this.nextSeq = 1;
    this.nextPacketId = 1;
    this.inFlight = null; // { packetId, seq }
    this.dupSeqs = new Set();

    this.stats = {
      generated: 0,
      acked: 0,
      bufferedCount: 0,
      droppedOverflow: 0,
      reconnectAttempts: 0,
      reconnectSuccesses: 0,
      hasConnectedOnce: false,
      backoffDelaysMs: [],
      disconnections: 0,
    };
  }

  _allocPacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = (this.nextPacketId % 65535) + 1;
    return id;
  }

  _defaultReading(seq) {
    // Deterministic gentle sine wave with small noise to simulate a DHT22/BME280 sensor.
    const tempC = Number((23.5 + Math.sin(seq / 3) * 1.4).toFixed(2));
    const humidityPct = Number((54.0 + Math.cos(seq / 4) * 4.2).toFixed(1));
    return { tempC, humidityPct };
  }

  start({ startSampling = true } = {}) {
    this.stopped = false;
    this._connect();
    if (startSampling) {
      this.startSampling();
    }
  }

  startSampling() {
    if (this.samplingActive) return;
    this.samplingActive = true;
    this.sampleTimer = setInterval(() => {
      this.publishSample();
    }, this.sampleIntervalMs);
  }

  stopSampling() {
    this.samplingActive = false;
    if (this.sampleTimer) {
      clearInterval(this.sampleTimer);
      this.sampleTimer = null;
    }
  }

  stop() {
    this.stopped = true;
    this.stopSampling();
    this._clearTimers();
    this.connected = false;
    this.inFlight = null;

    if (this.socket && !this.socket.destroyed) {
      try {
        this.socket.write(encodeDisconnect());
      } catch {
        // Ignore close errors.
      }
      this.socket.end();
      this.socket.destroy();
    }
    this.socket = null;
  }

  /**
   * Generate one reading, enqueue it, and either publish live or buffer offline.
   */
  publishSample() {
    const seq = this.nextSeq++;
    const values = this.readingGenerator(seq);
    const mustBuffer = !this.connected || !this.buffer.isEmpty() || this.inFlight !== null;

    const reading = {
      deviceId: this.deviceId,
      seq,
      timestamp: new Date().toISOString(),
      ...values,
      buffered: mustBuffer,
    };

    const { dropped } = this.buffer.push(reading);
    this.stats.generated += 1;

    if (dropped) {
      this.stats.droppedOverflow += 1;
      this.logger(
        `[SENSOR] Buffer full (${this.buffer.maxSize}) - dropped oldest seq=${dropped.seq}`
      );
    }

    if (mustBuffer) {
      this.stats.bufferedCount += 1;
      this.logger(
        `[SENSOR] Buffered offline seq=${seq} (queue=${this.buffer.size}, connected=${this.connected})`
      );
    }

    this._pump();
    return reading;
  }

  _clearTimers() {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.ackTimer) {
      clearTimeout(this.ackTimer);
      this.ackTimer = null;
    }
  }

  _connect() {
    if (this.stopped) return;
    if (this.stats.hasConnectedOnce) {
      this.stats.reconnectAttempts += 1;
      this.logger(`[SENSOR] Reconnect attempt #${this.stats.reconnectAttempts} to ${this.host}:${this.port}...`);
    } else {
      this.logger(`[SENSOR] Connecting to mqtt://${this.host}:${this.port}...`);
    }

    const parser = new MqttFrameParser();
    const socket = net.createConnection({ host: this.host, port: this.port });
    this.socket = socket;

    socket.on('connect', () => {
      socket.write(
        encodeConnect({
          clientId: this.deviceId,
          keepAlive: this.keepAliveSec,
          cleanSession: true,
        })
      );
    });

    socket.on('data', (chunk) => {
      let packets;
      try {
        packets = parser.push(chunk);
      } catch (err) {
        this.logger(`[SENSOR] Protocol error: ${err.message}`);
        socket.destroy();
        return;
      }
      for (const packet of packets) {
        this._handlePacket(packet);
      }
    });

    socket.on('error', (err) => {
      if (!this.stopped) {
        this.logger(`[SENSOR] Socket error: ${err.code || err.message}`);
      }
    });

    socket.on('close', () => {
      const wasConnected = this.connected;
      this.connected = false;
      this.socket = null;

      if (this.pingTimer) {
        clearInterval(this.pingTimer);
        this.pingTimer = null;
      }
      if (this.ackTimer) {
        clearTimeout(this.ackTimer);
        this.ackTimer = null;
      }

      if (this.inFlight) {
        // Delivery was not ACKed; keep reading at head and mark DUP for resend.
        this.dupSeqs.add(this.inFlight.seq);
        this.buffer.updateHead({ buffered: true });
        this.inFlight = null;
      }

      if (wasConnected) {
        this.stats.disconnections += 1;
        this.buffer.markAllBuffered();
        this.logger('[SENSOR] Connection lost. Entering offline buffer + backoff mode.');
      }

      if (!this.stopped) {
        this._scheduleReconnect();
      }
    });
  }

  _scheduleReconnect() {
    if (this.reconnectTimer || this.stopped) return;
    const delayMs = this.backoff.nextDelayMs();
    this.stats.backoffDelaysMs.push(delayMs);
    this.logger(`[SENSOR] Next reconnect in ${delayMs}ms (backoff attempt ${this.backoff.attempt})`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this._connect();
    }, delayMs);
  }

  _handlePacket(packet) {
    switch (packet.type) {
      case 'CONNACK': {
        if (packet.returnCode !== 0) {
          this.logger(`[SENSOR] Connection refused by broker (code ${packet.returnCode})`);
          this.socket.destroy();
          return;
        }
        this.connected = true;
        this.backoff.reset();

        if (this.stats.hasConnectedOnce) {
          this.stats.reconnectSuccesses += 1;
          this.logger(
            `[SENSOR] Reconnected! Flushing ${this.buffer.size} buffered reading(s)...`
          );
        } else {
          this.stats.hasConnectedOnce = true;
          this.logger(`[SENSOR] Connected to broker (queue=${this.buffer.size})`);
        }

        this.pingTimer = setInterval(() => {
          if (this.connected && this.socket && !this.socket.destroyed) {
            this.socket.write(encodePingreq());
          }
        }, Math.max(2000, this.keepAliveSec * 500));

        this._pump();
        break;
      }

      case 'PUBACK': {
        if (this.inFlight && packet.packetId === this.inFlight.packetId) {
          const ackedSeq = this.inFlight.seq;
          if (this.ackTimer) {
            clearTimeout(this.ackTimer);
            this.ackTimer = null;
          }
          this.inFlight = null;
          this.dupSeqs.delete(ackedSeq);
          const item = this.buffer.shift();
          this.stats.acked += 1;
          if (item && item.buffered) {
            this.logger(`[SENSOR] PUBACK seq=${ackedSeq} (flushed from buffer, remaining=${this.buffer.size})`);
          } else {
            this.logger(`[SENSOR] PUBACK seq=${ackedSeq} (live)`);
          }
          this._pump();
        }
        break;
      }

      default:
        break;
    }
  }

  _pump() {
    if (!this.connected || !this.socket || this.socket.destroyed) return;
    if (this.inFlight !== null) return;

    const head = this.buffer.peek();
    if (!head) return;

    const packetId = this._allocPacketId();
    const dup = this.dupSeqs.has(head.seq);
    this.inFlight = { packetId, seq: head.seq };

    const packet = encodePublish({
      topic: this.topic,
      payload: JSON.stringify(head),
      qos: 1,
      dup,
      packetId,
    });

    const mode = head.buffered ? 'FLUSH' : 'LIVE';
    this.logger(
      `[SENSOR] Publishing seq=${head.seq} [${mode}${dup ? ',DUP' : ''}] temp=${head.tempC}C humidity=${head.humidityPct}%`
    );

    try {
      this.socket.write(packet);
    } catch (err) {
      this.logger(`[SENSOR] Write failed for seq=${head.seq}: ${err.message}`);
      this.dupSeqs.add(head.seq);
      this.buffer.updateHead({ buffered: true });
      this.inFlight = null;
      this.socket.destroy();
      return;
    }

    this.ackTimer = setTimeout(() => {
      if (this.inFlight && this.inFlight.packetId === packetId) {
        this.logger(`[SENSOR] PUBACK timeout for seq=${head.seq}. Closing socket to retry.`);
        if (this.socket && !this.socket.destroyed) {
          this.socket.destroy();
        }
      }
    }, this.ackTimeoutMs);
  }
}

module.exports = { SensorNode };

if (require.main === module) {
  const host = process.env.MQTT_HOST || '127.0.0.1';
  const port = Number(process.env.MQTT_PORT || 1883);
  const deviceId = process.env.DEVICE_ID || 'sensor-01';
  const sampleIntervalMs = Number(process.env.SAMPLE_INTERVAL_MS || 1500);
  const bufferPath = process.env.BUFFER_PATH || path.join('data', `${deviceId}_buffer.jsonl`);

  const sensor = new SensorNode({ deviceId, host, port, sampleIntervalMs, bufferPath });
  sensor.start();

  process.on('SIGINT', () => {
    sensor.stop();
    process.exit(0);
  });
}
