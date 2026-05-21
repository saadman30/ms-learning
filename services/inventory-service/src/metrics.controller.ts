import { Controller, Get, Inject } from '@nestjs/common';
import { Channel } from 'amqplib';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { ConsumerMetrics } from '../../../shared/src/consumer-metrics';
import { CircuitBreaker } from '../../../shared/src/circuit-breaker';
import { BackpressureMonitor } from '../../../shared/src/backpressure';
import { getQueueStats } from '../../../shared/src/event-consumer';
import { SERVICE_QUEUE_CONFIG } from '../../../shared/src/rabbitmq-topology';
import {
  RABBIT_CHANNEL,
  CONSUMER_METRICS,
  CONSUMER_CIRCUIT,
  BACKPRESSURE_MONITOR,
} from './rabbit.module';
import { InventoryService } from './inventory.service';
import { getChaosConfig } from '../../../shared/src/chaos-engine';

@Controller('metrics')
export class MetricsController {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(CONSUMER_METRICS) private readonly consumerMetrics: ConsumerMetrics,
    @Inject(CONSUMER_CIRCUIT) private readonly consumerBreaker: CircuitBreaker,
    @Inject(BACKPRESSURE_MONITOR)
    private readonly backpressure: BackpressureMonitor,
    private readonly inventory: InventoryService,
  ) {}

  @Get()
  async getMetrics() {
    const config = SERVICE_QUEUE_CONFIG['inventory-service'];
    const outbox = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM outbox WHERE published_at IS NULL`,
    );
    const processed = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM processed_events`,
    );
    const reservations = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM reservations`,
    );

    const mainStats = await getQueueStats(this.channel, config.main);
    const retryStats = await getQueueStats(this.channel, config.retry);
    const dlqStats = await getQueueStats(this.channel, config.dlq);

    return {
      service: 'inventory-service',
      instance: process.env.INSTANCE_ID || 'default',
      timestamp: new Date().toISOString(),
      queues: {
        main: mainStats.depth,
        retry: retryStats.depth,
        dlq: dlqStats.depth,
        consumers: mainStats.consumers,
        consumer_lag: mainStats.depth + retryStats.depth,
        retry_rate: this.consumerMetrics.snapshot().retry_rate,
      },
      consumer: this.consumerMetrics.snapshot(),
      circuit_breaker: {
        consumer: this.consumerBreaker.snapshot(),
        publish: this.inventory.getOutbox().getPublishCircuitBreaker().snapshot(),
      },
      backpressure: this.backpressure.snapshot(),
      outbox: {
        unpublished_count: parseInt(outbox.rows[0].count, 10),
      },
      database: {
        processed_events: parseInt(processed.rows[0].count, 10),
        reservations: parseInt(reservations.rows[0].count, 10),
        inventory: await this.inventory.getInventoryState(),
      },
      chaos: getChaosConfig(),
    };
  }
}
