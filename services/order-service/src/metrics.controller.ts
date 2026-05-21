import { Controller, Get, Inject } from '@nestjs/common';
import { Channel } from 'amqplib';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { ConsumerMetrics } from '../../../shared/src/consumer-metrics';
import { CONSUMER_METRICS } from './rabbit.module';
import { getQueueDepth } from '../../../shared/src/event-consumer';
import {
  QUEUES,
  SERVICE_QUEUE_CONFIG,
} from '../../../shared/src/rabbitmq-topology';
import { RABBIT_CHANNEL } from './rabbit.module';
import { OrdersService } from './orders.service';

@Controller('metrics')
export class MetricsController {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    private readonly orders: OrdersService,
    @Inject(CONSUMER_METRICS) private readonly consumerMetrics: ConsumerMetrics,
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

    return {
      service: 'order-service',
      timestamp: new Date().toISOString(),
      queues: {
        main: await getQueueDepth(this.channel, config.main),
        retry: await getQueueDepth(this.channel, config.retry),
        dlq: await getQueueDepth(this.channel, config.dlq),
      },
      consumer: this.consumerMetrics.snapshot(),
      outbox: {
        unpublished_count: parseInt(unpublished.rows[0].count, 10),
        backlog: outboxBacklog,
      },
      database: {
        processed_events: parseInt(processedDb.rows[0].count, 10),
        orders_by_status: await this.orders.getOrderStats(),
      },
      dlq_queue_name: QUEUES.ORDER_SERVICE_DLQ,
    };
  }
}
