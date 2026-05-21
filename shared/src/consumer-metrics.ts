export class ConsumerMetrics {
  processedEvents = 0;
  failedEvents = 0;
  retries = 0;
  dlqCount = 0;
  idempotentSkips = 0;
  private processingTimes: number[] = [];

  recordProcessed(durationMs: number) {
    this.processedEvents++;
    this.processingTimes.push(durationMs);
    if (this.processingTimes.length > 500) {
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

  getAverageProcessingTimeMs(): number {
    if (this.processingTimes.length === 0) return 0;
    const sum = this.processingTimes.reduce((a, b) => a + b, 0);
    return Math.round((sum / this.processingTimes.length) * 100) / 100;
  }

  snapshot() {
    return {
      processed_events: this.processedEvents,
      failed_events: this.failedEvents,
      retries: this.retries,
      dlq_count: this.dlqCount,
      idempotent_skips: this.idempotentSkips,
      average_processing_time_ms: this.getAverageProcessingTimeMs(),
    };
  }
}
