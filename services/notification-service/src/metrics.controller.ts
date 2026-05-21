import { Controller, Get, Inject } from '@nestjs/common';
import { Channel } from 'amqplib';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { ConsumerMetrics } from '../../../shared/src/consumer-metrics';
import { getQueueDepth } from '../../../shared/src/event-consumer';
import { SERVICE_QUEUE_CONFIG } from '../../../shared/src/rabbitmq-topology';
import { RABBIT_CHANNEL, CONSUMER_METRICS } from './rabbit.module';
import { NotificationService } from './notification.service';

@Controller('metrics')
export class MetricsController {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(CONSUMER_METRICS) private readonly consumerMetrics: ConsumerMetrics,
    private readonly notifications: NotificationService,
  ) {}

  @Get()
  async getMetrics() {
    const config = SERVICE_QUEUE_CONFIG['notification-service'];
    const processed = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM processed_events`,
    );

    return {
      service: 'notification-service',
      timestamp: new Date().toISOString(),
      queues: {
        main: await getQueueDepth(this.channel, config.main),
        retry: await getQueueDepth(this.channel, config.retry),
        dlq: await getQueueDepth(this.channel, config.dlq),
      },
      consumer: this.consumerMetrics.snapshot(),
      database: {
        processed_events: parseInt(processed.rows[0].count, 10),
        notifications: await this.notifications.getNotificationStats(),
      },
    };
  }
}
