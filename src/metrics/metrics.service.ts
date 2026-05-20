import { Injectable } from '@nestjs/common';

export interface RequestMetric {
  success: boolean;
  durationMs: number;
  endpoint: 'async' | 'sync' | 'unsafe';
}

@Injectable()
export class MetricsService {
  private totalOrdersCreated = 0;
  private failedOrders = 0;
  private totalDurationMs = 0;
  private requestCount = 0;
  private byEndpoint: Record<
    string,
    { count: number; totalMs: number; success: number }
  > = {};

  record(metric: RequestMetric) {
    this.requestCount++;
    this.totalDurationMs += metric.durationMs;

    if (!this.byEndpoint[metric.endpoint]) {
      this.byEndpoint[metric.endpoint] = { count: 0, totalMs: 0, success: 0 };
    }
    const bucket = this.byEndpoint[metric.endpoint];
    bucket.count++;
    bucket.totalMs += metric.durationMs;
    if (metric.success) {
      bucket.success++;
      this.totalOrdersCreated++;
    } else {
      this.failedOrders++;
    }
  }

  getSnapshot() {
    const endpointStats: Record<
      string,
      { request_count: number; average_latency_ms: number; success_rate: number }
    > = {};

    for (const [name, data] of Object.entries(this.byEndpoint)) {
      endpointStats[name] = {
        request_count: data.count,
        average_latency_ms:
          data.count > 0
            ? Math.round((data.totalMs / data.count) * 100) / 100
            : 0,
        success_rate:
          data.count > 0
            ? Math.round((data.success / data.count) * 10000) / 100
            : 0,
      };
    }

    return {
      total_orders_created: this.totalOrdersCreated,
      failed_orders: this.failedOrders,
      average_request_latency_ms:
        this.requestCount > 0
          ? Math.round((this.totalDurationMs / this.requestCount) * 100) / 100
          : 0,
      request_count: this.requestCount,
      by_endpoint: endpointStats,
    };
  }

  reset() {
    this.totalOrdersCreated = 0;
    this.failedOrders = 0;
    this.totalDurationMs = 0;
    this.requestCount = 0;
    this.byEndpoint = {};
  }
}
