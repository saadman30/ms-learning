export class ConsumerMetrics {
  processedEvents = 0;
  failedEvents = 0;
  retries = 0;
  dlqCount = 0;
  idempotentSkips = 0;
  outOfOrderSkips = 0;
  backpressurePauses = 0;
  activeConsumers = 1;
  private processingTimes: number[] = [];

  setActiveConsumers(count: number) {
    this.activeConsumers = count;
  }

  recordProcessed(durationMs: number) {
    this.processedEvents++;
    this.processingTimes.push(durationMs);
    if (this.processingTimes.length > 1000) {
      this.processingTimes.shift();
    }
  }

  recordRetry() {
    this.retries++;
  }

  recordFailed() {
    this.failedEvents++;
  }

  recordDlq() {
    this.dlqCount++;
  }

  recordIdempotentSkip() {
    this.idempotentSkips++;
  }

  recordOutOfOrderSkip() {
    this.outOfOrderSkips++;
  }

  recordBackpressurePause() {
    this.backpressurePauses++;
  }

  getAverageProcessingTimeMs(): number {
    if (this.processingTimes.length === 0) return 0;
    const sum = this.processingTimes.reduce((a, b) => a + b, 0);
    return Math.round((sum / this.processingTimes.length) * 100) / 100;
  }

  getP95ProcessingTimeMs(): number {
    if (this.processingTimes.length === 0) return 0;
    const sorted = [...this.processingTimes].sort((a, b) => a - b);
    const idx = Math.ceil(sorted.length * 0.95) - 1;
    return sorted[Math.max(0, idx)];
  }

  getSuccessRate(): number {
    const total = this.processedEvents + this.failedEvents;
    if (total === 0) return 1;
    return Math.round((this.processedEvents / total) * 10000) / 10000;
  }

  getFailureRate(): number {
    const total = this.processedEvents + this.failedEvents;
    if (total === 0) return 0;
    return Math.round((this.failedEvents / total) * 10000) / 10000;
  }

  snapshot() {
    return {
      processed_events: this.processedEvents,
      failed_events: this.failedEvents,
      retries: this.retries,
      dlq_count: this.dlqCount,
      idempotent_skips: this.idempotentSkips,
      out_of_order_skips: this.outOfOrderSkips,
      backpressure_pauses: this.backpressurePauses,
      active_consumers: this.activeConsumers,
      average_processing_time_ms: this.getAverageProcessingTimeMs(),
      p95_processing_time_ms: this.getP95ProcessingTimeMs(),
      success_rate: this.getSuccessRate(),
      failure_rate: this.getFailureRate(),
      retry_rate:
        this.processedEvents + this.retries === 0
          ? 0
          : Math.round(
              (this.retries / (this.processedEvents + this.retries)) * 10000,
            ) / 10000,
    };
  }
}
