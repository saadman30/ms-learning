import { Controller, Get, Inject } from '@nestjs/common';
import { Channel } from 'amqplib';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { ConsumerMetrics } from '../../../shared/src/consumer-metrics';
import { getQueueDepth } from '../../../shared/src/event-consumer';
import { SERVICE_QUEUE_CONFIG } from '../../../shared/src/rabbitmq-topology';
import { RABBIT_CHANNEL, CONSUMER_METRICS } from './rabbit.module';
import { InventoryService } from './inventory.service';

@Controller('metrics')
export class MetricsController {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(CONSUMER_METRICS) private readonly consumerMetrics: ConsumerMetrics,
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

    return {
      service: 'inventory-service',
      timestamp: new Date().toISOString(),
      queues: {
        main: await getQueueDepth(this.channel, config.main),
        retry: await getQueueDepth(this.channel, config.retry),
        dlq: await getQueueDepth(this.channel, config.dlq),
      },
      consumer: this.consumerMetrics.snapshot(),
      outbox: {
        unpublished_count: parseInt(outbox.rows[0].count, 10),
      },
      database: {
        processed_events: parseInt(processed.rows[0].count, 10),
        reservations: parseInt(reservations.rows[0].count, 10),
        inventory: await this.inventory.getInventoryState(),
      },
    };
  }
}
