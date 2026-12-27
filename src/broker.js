'use strict';

/**
 * Minimal local MQTT 3.1.1 TCP broker for running and verifying
 * IoT publish/subscribe reliability without external services.
 */

const net = require('node:net');
const {
  MqttFrameParser,
  encodeConnack,
  encodePuback,
  encodePublish,
  encodeSuback,
  encodePingresp,
  topicMatches,
} = require('./mqtt-protocol');

class MqttBroker {
  constructor({ host = '127.0.0.1', port = 1883, logger = console.log } = {}) {
    this.host = host;
    this.port = port;
    this.logger = logger;
    this.server = null;
    this.clients = new Set();
    this.nextPacketId = 1;
    this.stats = {
      connections: 0,
      publishesReceived: 0,
      publishesForwarded: 0,
      forcedDrops: 0,
    };
  }

  _allocPacketId() {
    const id = this.nextPacketId;
    this.nextPacketId = (this.nextPacketId % 65535) + 1;
    return id;
  }

  start() {
    if (this.server) return Promise.resolve(this.address());

    return new Promise((resolve, reject) => {
      const server = net.createServer((socket) => this._handleConnection(socket));
      server.on('error', reject);
      server.listen(this.port, this.host, () => {
        server.off('error', reject);
        this.server = server;
        const addr = server.address();
        this.logger(`[BROKER] Listening on mqtt://${addr.address}:${addr.port}`);
        resolve(addr);
      });
    });
  }

  address() {
    return this.server ? this.server.address() : null;
  }

  /**
   * Abruptly drop all active client sockets (simulates network loss / broker crash).
   */
  dropAllClients() {
    const count = this.clients.size;
    for (const client of this.clients) {
      client.socket.destroy();
    }
    this.clients.clear();
    this.stats.forcedDrops += count;
    if (count > 0) {
      this.logger(`[BROKER] Dropped ${count} active client socket(s)`);
    }
  }

  stop() {
    if (!this.server) return Promise.resolve();
    const server = this.server;
    this.server = null;

    for (const client of this.clients) {
      client.socket.destroy();
    }
    this.clients.clear();

    return new Promise((resolve) => {
      server.close(() => {
        this.logger('[BROKER] Stopped');
        resolve();
      });
    });
  }

  _handleConnection(socket) {
    const parser = new MqttFrameParser();
    const client = {
      socket,
      clientId: null,
      subscriptions: [],
    };
    this.clients.add(client);

    socket.on('data', (chunk) => {
      let packets;
      try {
        packets = parser.push(chunk);
      } catch (err) {
        this.logger(`[BROKER] Protocol error from ${client.clientId || 'unknown'}: ${err.message}`);
        socket.destroy();
        return;
      }
      for (const packet of packets) {
        this._handlePacket(client, packet);
      }
    });

    socket.on('close', () => {
      this.clients.delete(client);
      if (client.clientId) {
        this.logger(`[BROKER] Client disconnected: ${client.clientId}`);
      }
    });

    socket.on('error', () => {
      this.clients.delete(client);
    });
  }

  _handlePacket(client, packet) {
    switch (packet.type) {
      case 'CONNECT': {
        client.clientId = packet.clientId;
        this.stats.connections += 1;
        this.logger(`[BROKER] Client connected: ${client.clientId}`);
        client.socket.write(encodeConnack({ sessionPresent: false, returnCode: 0 }));
        break;
      }

      case 'SUBSCRIBE': {
        const returnCodes = [];
        for (const sub of packet.subscriptions) {
          client.subscriptions.push(sub);
          const granted = Math.min(sub.qos, 1);
          returnCodes.push(granted);
          this.logger(`[BROKER] ${client.clientId} subscribed to "${sub.topic}" (QoS ${granted})`);
        }
        client.socket.write(encodeSuback({ packetId: packet.packetId, returnCodes }));
        break;
      }

      case 'PUBLISH': {
        this.stats.publishesReceived += 1;
        if (packet.qos === 1 && packet.packetId !== null) {
          client.socket.write(encodePuback(packet.packetId));
        }
        this._forwardPublish(packet);
        break;
      }

      case 'PUBACK':
        // Broker accepts subscriber PUBACK without maintaining persistent inflight state.
        break;

      case 'PINGREQ':
        client.socket.write(encodePingresp());
        break;

      case 'DISCONNECT':
        client.socket.end();
        break;

      default:
        break;
    }
  }

  _forwardPublish(packet) {
    for (const client of this.clients) {
      if (!client.clientId || client.socket.destroyed) continue;
      const matched = client.subscriptions.find((sub) => topicMatches(sub.topic, packet.topic));
      if (!matched) continue;

      const qos = Math.min(packet.qos, matched.qos, 1);
      const out = encodePublish({
        topic: packet.topic,
        payload: packet.payload,
        qos,
        dup: packet.dup,
        retain: packet.retain,
        packetId: qos > 0 ? this._allocPacketId() : 0,
      });
      client.socket.write(out);
      this.stats.publishesForwarded += 1;
    }
  }
}

module.exports = { MqttBroker };

if (require.main === module) {
  const host = process.env.MQTT_HOST || '127.0.0.1';
  const port = Number(process.env.MQTT_PORT || 1883);
  const broker = new MqttBroker({ host, port });
  broker.start().catch((err) => {
    console.error('[BROKER] Failed to start:', err.message);
    process.exit(1);
  });

  process.on('SIGINT', async () => {
    await broker.stop();
    process.exit(0);
  });
}
