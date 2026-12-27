'use strict';

/**
 * Exponential backoff with optional jitter for reliable MQTT reconnects.
 */

class Backoff {
  constructor({
    initialDelayMs = 500,
    maxDelayMs = 30000,
    factor = 2,
    jitterRatio = 0.2,
    randomFn = Math.random,
  } = {}) {
    this.initialDelayMs = initialDelayMs;
    this.maxDelayMs = maxDelayMs;
    this.factor = factor;
    this.jitterRatio = jitterRatio;
    this.randomFn = randomFn;
    this.attempt = 0;
  }

  nextDelayMs() {
    const base = Math.min(
      this.maxDelayMs,
      this.initialDelayMs * Math.pow(this.factor, this.attempt)
    );
    this.attempt += 1;

    if (this.jitterRatio <= 0) {
      return Math.round(base);
    }

    // Spread jitter symmetrically around base delay to avoid reconnect storms.
    const spread = base * this.jitterRatio;
    const jitter = (this.randomFn() * 2 - 1) * spread;
    return Math.max(0, Math.round(base + jitter));
  }

  reset() {
    this.attempt = 0;
  }
}

module.exports = { Backoff };
