'use strict';

/**
 * Bounded FIFO offline buffer with optional JSONL disk persistence.
 * Uses a drop-oldest overflow policy so memory/storage stay bounded
 * while keeping the most recent telemetry readings.
 */

const fs = require('node:fs');
const path = require('node:path');

class OfflineBuffer {
  constructor({ maxSize = 100, persistPath = null } = {}) {
    if (!Number.isInteger(maxSize) || maxSize < 1) {
      throw new Error('maxSize must be a positive integer');
    }
    this.maxSize = maxSize;
    this.persistPath = persistPath;
    this.items = [];
    this.droppedCount = 0;

    if (this.persistPath) {
      this._loadFromDisk();
    }
  }

  get size() {
    return this.items.length;
  }

  isEmpty() {
    return this.items.length === 0;
  }

  /**
   * Append a reading. Drops the oldest entry if the buffer is full.
   * Returns { dropped } indicating whether an older item was evicted.
   */
  push(reading) {
    let dropped = null;
    if (this.items.length >= this.maxSize) {
      dropped = this.items.shift();
      this.droppedCount += 1;
    }
    this.items.push(reading);
    this._saveToDisk();
    return { dropped };
  }

  /**
   * Inspect the oldest reading without removing it (used until PUBACK arrives).
   */
  peek() {
    return this.items.length > 0 ? this.items[0] : null;
  }

  /**
   * Remove and return the oldest reading after delivery is confirmed.
   */
  shift() {
    if (this.items.length === 0) return null;
    const item = this.items.shift();
    this._saveToDisk();
    return item;
  }

  /**
   * Replace the head reading metadata (e.g. marking buffered=true on failed send).
   */
  updateHead(patch) {
    if (this.items.length === 0) return;
    this.items[0] = { ...this.items[0], ...patch };
    this._saveToDisk();
  }

  /**
   * Mark every queued item as having been buffered offline.
   */
  markAllBuffered() {
    let changed = false;
    for (const item of this.items) {
      if (!item.buffered) {
        item.buffered = true;
        changed = true;
      }
    }
    if (changed) this._saveToDisk();
  }

  clear() {
    this.items = [];
    this._saveToDisk();
  }

  _loadFromDisk() {
    if (!fs.existsSync(this.persistPath)) return;
    const raw = fs.readFileSync(this.persistPath, 'utf8');
    const lines = raw.split(/\r?\n/).filter(Boolean);
    const loaded = [];
    for (const line of lines) {
      try {
        loaded.push(JSON.parse(line));
      } catch {
        // Ignore truncated trailing line caused by sudden power loss.
      }
    }
    if (loaded.length > this.maxSize) {
      const overflow = loaded.length - this.maxSize;
      this.droppedCount += overflow;
      this.items = loaded.slice(overflow);
    } else {
      this.items = loaded;
    }
  }

  _saveToDisk() {
    if (!this.persistPath) return;
    const dir = path.dirname(this.persistPath);
    fs.mkdirSync(dir, { recursive: true });
    const content = this.items.map((item) => JSON.stringify(item)).join('\n');
    const tmpPath = `${this.persistPath}.tmp`;
    fs.writeFileSync(tmpPath, content ? `${content}\n` : '', 'utf8');
    fs.renameSync(tmpPath, this.persistPath);
  }
}

module.exports = { OfflineBuffer };
