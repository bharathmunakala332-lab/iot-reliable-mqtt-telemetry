'use strict';

/**
 * MQTT 3.1.1 telemetry subscriber with reconnect logic, QoS 1 acknowledgements,
 * sequence-based deduplication, and JSONL evidence logging.
 */

const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const { Backoff } = require('./backoff');
const {
  MqttFrameParser,
  encodeConnect,
  encodeDisconnect,
  encodePingreq,
  encodePuback,
  encodeSubscribe,
} = require('./mqtt-protocol');

class TelemetrySubscriber {
  constructor({
    host = '127.0.0.1',
    port = 1883,
    clientId = 'telemetry-subscriber-01',
    topic = 'iot/+/telemetry',
    outputPath = null,
    keepAliveSec = 15,
    backoffOptions = { initialDelayMs: 200, maxDelayMs: 5000, factor: 2, jitterRatio: 0.2 },
    logger = console.log,
  } = {}) {
    this.host = host;
    this.port = port;
    this.clientId = clientId;
    this.topic = topic;
    this.outputPath = outputPath;
    this.keepAliveSec = keepAliveSec;
    this.backoff = new Backoff(backoffOptions);
    this.logger = logger;

    this.socket = null;
    this.connected = false;
    this.stopped = false;
    this.reconnectTimer = null;
    this.pingTimer = null;
    this.nextPacketId = 1;

    this.seenKeys = new Set();
    this.received = [];
    this.duplicateCount = 0;
  }

  _allocPacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = (this.nextPacketId % 65535) + 1;
    return id;
  }

  start() {
    this.stopped = false;
    if (this.outputPath) {
      fs.mkdirSync(path.dirname(this.outputPath), { recursive: true });
      fs.writeFileSync(this.outputPath, '', 'utf8');
    }
    this._connect();
  }

  stop() {
    this.stopped = true;
    this.connected = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.socket && !this.socket.destroyed) {
      try {
        this.socket.write(encodeDisconnect());
      } catch {
        // Ignore write errors while closing.
      }
      this.socket.end();
      this.socket.destroy();
    }
    this.socket = null;
  }

  _connect() {
    if (this.stopped) return;
    const parser = new MqttFrameParser();
    const socket = net.createConnection({ host: this.host, port: this.port });
    this.socket = socket;

    socket.on('connect', () => {
      socket.write(
        encodeConnect({
          clientId: this.clientId,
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
        this.logger(`[SUB] Protocol error: ${err.message}`);
        socket.destroy();
        return;
      }
      for (const packet of packets) {
        this._handlePacket(packet);
      }
    });

    socket.on('error', () => {
      // Handled uniformly in close listener.
    });

    socket.on('close', () => {
      const wasConnected = this.connected;
      this.connected = false;
      this.socket = null;
      if (this.pingTimer) {
        clearInterval(this.pingTimer);
        this.pingTimer = null;
      }
      if (!this.stopped) {
        const delayMs = this.backoff.nextDelayMs();
        if (wasConnected) {
          this.logger(`[SUB] Disconnected. Reconnecting in ${delayMs}ms...`);
        }
        this.reconnectTimer = setTimeout(() => {
          this.reconnectTimer = null;
          this._connect();
        }, delayMs);
      }
    });
  }

  _handlePacket(packet) {
    switch (packet.type) {
      case 'CONNACK': {
        if (packet.returnCode !== 0) {
          this.logger(`[SUB] Broker rejected connection (code ${packet.returnCode})`);
          this.socket.destroy();
          return;
        }
        this.connected = true;
        this.backoff.reset();
        this.socket.write(
          encodeSubscribe({
            packetId: this._allocPacketId(),
            subscriptions: [{ topic: this.topic, qos: 1 }],
          })
        );
        this.pingTimer = setInterval(() => {
          if (this.connected && this.socket && !this.socket.destroyed) {
            this.socket.write(encodePingreq());
          }
        }, Math.max(2000, this.keepAliveSec * 500));
        break;
      }

      case 'SUBACK': {
        this.logger(`[SUB] Ready and subscribed to "${this.topic}"`);
        break;
      }

      case 'PUBLISH': {
        if (packet.qos === 1 && packet.packetId !== null && this.socket && !this.socket.destroyed) {
          this.socket.write(encodePuback(packet.packetId));
        }
        this._recordReading(packet);
        break;
      }

      default:
        break;
    }
  }

  _recordReading(packet) {
    const receivedAt = new Date().toISOString();
    let reading;
    try {
      reading = JSON.parse(packet.payload.toString('utf8'));
    } catch {
      this.logger(`[SUB] Ignored non-JSON payload on ${packet.topic}`);
      return;
    }

    const key = `${reading.deviceId}:${reading.seq}`;
    if (this.seenKeys.has(key)) {
      this.duplicateCount += 1;
      this.logger(`[SUB] Duplicate ignored: ${key} (MQTT DUP=${packet.dup})`);
      return;
    }

    this.seenKeys.add(key);
    const entry = {
      topic: packet.topic,
      receivedAt,
      qos: packet.qos,
      dup: packet.dup,
      ...reading,
    };
    this.received.push(entry);

    if (this.outputPath) {
      fs.appendFileSync(this.outputPath, `${JSON.stringify(entry)}\n`, 'utf8');
    }

    const mode = entry.buffered ? 'BUFFERED' : 'LIVE';
    this.logger(
      `[SUB] Received seq=${entry.seq} [${mode}] temp=${entry.tempC}C humidity=${entry.humidityPct}%`
    );
  }
}

module.exports = { TelemetrySubscriber };

if (require.main === module) {
  const host = process.env.MQTT_HOST || '127.0.0.1';
  const port = Number(process.env.MQTT_PORT || 1883);
  const topic = process.env.MQTT_TOPIC || 'iot/+/telemetry';
  const outputPath = process.env.OUTPUT_PATH || path.join('evidence', 'received_readings.jsonl');

  const sub = new TelemetrySubscriber({ host, port, topic, outputPath });
  sub.start();

  process.on('SIGINT', () => {
    sub.stop();
    process.exit(0);
  });
}
