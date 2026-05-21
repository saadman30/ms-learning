import { Controller, Get, Inject } from '@nestjs/common';
import { Channel } from 'amqplib';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { ConsumerMetrics } from '../../../shared/src/consumer-metrics';
import { CircuitBreaker } from '../../../shared/src/circuit-breaker';
import { BackpressureMonitor } from '../../../shared/src/backpressure';
import {
  CONSUMER_METRICS,
  RABBIT_CHANNEL,
  CONSUMER_CIRCUIT,
  BACKPRESSURE_MONITOR,
} from './rabbit.module';
import { getQueueStats } from '../../../shared/src/event-consumer';
import {
  QUEUES,
  SERVICE_QUEUE_CONFIG,
} from '../../../shared/src/rabbitmq-topology';
import { OrdersService } from './orders.service';
import { getChaosConfig } from '../../../shared/src/chaos-engine';

@Controller('metrics')
export class MetricsController {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    private readonly orders: OrdersService,
    @Inject(CONSUMER_METRICS) private readonly consumerMetrics: ConsumerMetrics,
    @Inject(CONSUMER_CIRCUIT) private readonly consumerBreaker: CircuitBreaker,
    @Inject(BACKPRESSURE_MONITOR)
    private readonly backpressure: BackpressureMonitor,
  ) {}

  @Get()
  async getMetrics() {
    const config = SERVICE_QUEUE_CONFIG['order-service'];
    const outboxBacklog = await this.orders.getOutbox().getBacklogCount();
    const unpublished = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM outbox WHERE published_at IS NULL`,
    );
    const processedDb = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM processed_events`,
    );

    const mainStats = await getQueueStats(this.channel, config.main);
    const retryStats = await getQueueStats(this.channel, config.retry);
    const dlqStats = await getQueueStats(this.channel, config.dlq);

    return {
      service: 'order-service',
      instance: process.env.INSTANCE_ID || 'default',
      timestamp: new Date().toISOString(),
      queues: {
        main: mainStats.depth,
        retry: retryStats.depth,
        dlq: dlqStats.depth,
        consumers: mainStats.consumers,
        consumer_lag: mainStats.depth + retryStats.depth,
        message_rate_estimate: this.consumerMetrics.snapshot().processed_events,
        retry_rate: this.consumerMetrics.snapshot().retry_rate,
      },
      consumer: this.consumerMetrics.snapshot(),
      circuit_breaker: {
        consumer: this.consumerBreaker.snapshot(),
        publish: this.orders.getOutbox().getPublishCircuitBreaker().snapshot(),
      },
      backpressure: this.backpressure.snapshot(),
      outbox: {
        unpublished_count: parseInt(unpublished.rows[0].count, 10),
        backlog: outboxBacklog,
      },
      database: {
        processed_events: parseInt(processedDb.rows[0].count, 10),
        orders_by_status: await this.orders.getOrderStats(),
      },
      chaos: getChaosConfig(),
      dlq_queue_name: QUEUES.ORDER_SERVICE_DLQ,
    };
  }
}
