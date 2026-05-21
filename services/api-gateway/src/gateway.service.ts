import {
  Injectable,
  HttpException,
  HttpStatus,
  ServiceUnavailableException,
} from '@nestjs/common';
import { TokenBucketRateLimiter } from '../../../shared/src/rate-limiter';
import { StructuredLogger } from '../../../shared/src/structured-logger';
import { CircuitBreaker } from '../../../shared/src/circuit-breaker';
import {
  getChaosConfig,
  maybeInjectRequestFailure,
} from '../../../shared/src/chaos-engine';
import { CreateOrderDto } from './dto/create-order.dto';

@Injectable()
export class GatewayService {
  private readonly logger = new StructuredLogger('api-gateway');
  private readonly orderUrls: string[];
  private roundRobin = 0;
  private readonly rateLimiter: TokenBucketRateLimiter;
  private readonly orderBreaker: CircuitBreaker;
  private requestCount = 0;
  private successCount = 0;
  private failureCount = 0;
  private rateLimitedCount = 0;
  private latencies: number[] = [];

  constructor() {
    const urls =
      process.env.ORDER_SERVICE_URLS ||
      'http://order-service-1:3001,http://order-service-2:3001,http://order-service-3:3001';
    this.orderUrls = urls.split(',').map((u) => u.trim()).filter(Boolean);

    this.rateLimiter = new TokenBucketRateLimiter(
      parseInt(process.env.GATEWAY_RATE_LIMIT_CAPACITY || '200', 10),
      parseInt(process.env.GATEWAY_RATE_LIMIT_REFILL || '100', 10),
    );

    this.orderBreaker = new CircuitBreaker({
      name: 'order-service-upstream',
      failureThreshold: parseInt(
        process.env.CIRCUIT_BREAKER_FAILURE_THRESHOLD || '8',
        10,
      ),
      openDurationMs: parseInt(
        process.env.CIRCUIT_BREAKER_OPEN_MS || '15000',
        10,
      ),
    });
  }

  nextOrderUrl(): string {
    const url = this.orderUrls[this.roundRobin % this.orderUrls.length];
    this.roundRobin++;
    return url;
  }

  async proxyCreateOrder(
    dto: CreateOrderDto,
    headers: Record<string, string>,
  ) {
    if (!this.rateLimiter.tryConsume()) {
      this.rateLimitedCount++;
      throw new HttpException(
        { message: 'Rate limit exceeded', retryAfterMs: 1000 },
        HttpStatus.TOO_MANY_REQUESTS,
      );
    }

    this.requestCount++;
    const start = Date.now();

    try {
      await maybeInjectRequestFailure();

      const body = await this.orderBreaker.execute(async () => {
        const target = this.nextOrderUrl();
        const res = await fetch(`${target}/orders`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            ...headers,
          },
          body: JSON.stringify(dto),
        });

        const text = await res.text();
        let parsed: unknown = {};
        try {
          parsed = text ? JSON.parse(text) : {};
        } catch {
          parsed = { raw: text };
        }

        if (!res.ok) {
          throw new HttpException(
            parsed as string | Record<string, unknown>,
            res.status,
          );
        }

        return parsed;
      });

      const latencyMs = Date.now() - start;
      this.successCount++;
      this.recordLatency(latencyMs);

      this.logger.log('Order proxied', {
        correlationId: headers['x-correlation-id'],
        traceId: headers['x-trace-id'],
        status: 'proxied',
        latencyMs,
        chaos: getChaosConfig(),
      });

      return body;
    } catch (err) {
      const latencyMs = Date.now() - start;
      this.failureCount++;
      this.recordLatency(latencyMs);

      this.logger.error('Gateway proxy failed', {
        correlationId: headers['x-correlation-id'],
        traceId: headers['x-trace-id'],
        status: 'proxy_failed',
        latencyMs,
        error: (err as Error).message,
        circuit: this.orderBreaker.snapshot(),
      });

      if ((err as Error).message.includes('Circuit breaker OPEN')) {
        throw new ServiceUnavailableException('Order service circuit OPEN');
      }
      throw err;
    }
  }

  async proxyGetOrder(orderId: number, headers: Record<string, string>) {
    const target = this.nextOrderUrl();
    const res = await fetch(`${target}/orders/${orderId}`, {
      headers,
    });
    const text = await res.text();
    const parsed = text ? JSON.parse(text) : {};
    if (!res.ok) {
      throw new HttpException(parsed, res.status);
    }
    return parsed;
  }

  getMetricsSnapshot() {
    return {
      service: 'api-gateway',
      timestamp: new Date().toISOString(),
      upstreams: this.orderUrls,
      rate_limiter: this.rateLimiter.snapshot(),
      circuit_breaker: this.orderBreaker.snapshot(),
      requests: {
        total: this.requestCount,
        success: this.successCount,
        failures: this.failureCount,
        rate_limited: this.rateLimitedCount,
        success_rate:
          this.requestCount === 0
            ? 1
            : this.successCount / this.requestCount,
        failure_rate:
          this.requestCount === 0
            ? 0
            : this.failureCount / this.requestCount,
      },
      latency: {
        avg_ms: this.avgLatency(),
        p95_ms: this.p95Latency(),
      },
      chaos: getChaosConfig(),
    };
  }

  private recordLatency(ms: number) {
    this.latencies.push(ms);
    if (this.latencies.length > 1000) this.latencies.shift();
  }

  private avgLatency(): number {
    if (this.latencies.length === 0) return 0;
    const sum = this.latencies.reduce((a, b) => a + b, 0);
    return Math.round((sum / this.latencies.length) * 100) / 100;
  }

  private p95Latency(): number {
    if (this.latencies.length === 0) return 0;
    const sorted = [...this.latencies].sort((a, b) => a - b);
    const idx = Math.ceil(sorted.length * 0.95) - 1;
    return sorted[Math.max(0, idx)];
  }
}
