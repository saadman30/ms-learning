import { Injectable } from '@nestjs/common';

export interface RequestMetric {
  success: boolean;
  durationMs: number;
  endpoint: 'safe' | 'unsafe';
}

@Injectable()
export class MetricsService {
  private totalOrdersCreated = 0;
  private failedOrders = 0;
  private totalDurationMs = 0;
  private requestCount = 0;

  record(metric: RequestMetric) {
    this.requestCount++;
    this.totalDurationMs += metric.durationMs;
    if (metric.success) {
      this.totalOrdersCreated++;
    } else {
      this.failedOrders++;
    }
  }

  getSnapshot() {
    return {
      total_orders_created: this.totalOrdersCreated,
      failed_orders: this.failedOrders,
      average_execution_time_ms:
        this.requestCount > 0
          ? Math.round((this.totalDurationMs / this.requestCount) * 100) / 100
          : 0,
      request_count: this.requestCount,
    };
  }

  reset() {
    this.totalOrdersCreated = 0;
    this.failedOrders = 0;
    this.totalDurationMs = 0;
    this.requestCount = 0;
  }
}
