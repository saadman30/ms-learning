import {
  Global,
  Inject,
  Module,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { Channel } from 'amqplib';
import { Pool } from 'pg';
import { createChannel, closeRabbit } from '../../../shared/src/rabbitmq-connection';
import { ConsumerMetrics } from '../../../shared/src/consumer-metrics';
import {
  startEventConsumer,
  startRetryDispatcher,
} from '../../../shared/src/event-consumer';
import { StructuredLogger } from '../../../shared/src/structured-logger';
import { SERVICE_QUEUE_CONFIG } from '../../../shared/src/rabbitmq-topology';
import type {
  DomainEvent,
  OrderConfirmedPayload,
  OrderFailedPayload,
} from '../../../shared/src/events';
import { PG_POOL, DatabaseModule } from '../../../shared/src/database.module';
import { NotificationService } from './notification.service';

export const RABBIT_CHANNEL = 'RABBIT_CHANNEL';
export const CONSUMER_METRICS = 'CONSUMER_METRICS';

@Global()
@Module({
  imports: [DatabaseModule.forRoot()],
  providers: [
    NotificationService,
    ConsumerMetrics,
    {
      provide: CONSUMER_METRICS,
      useExisting: ConsumerMetrics,
    },
    {
      provide: RABBIT_CHANNEL,
      useFactory: async () => createChannel(true),
    },
  ],
  exports: [
    RABBIT_CHANNEL,
    CONSUMER_METRICS,
    ConsumerMetrics,
    NotificationService,
    DatabaseModule,
  ],
})
export class RabbitModule implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new StructuredLogger('notification-service');
  private readonly config = SERVICE_QUEUE_CONFIG['notification-service'];

  constructor(
    private readonly notifications: NotificationService,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(PG_POOL) private readonly pool: Pool,
    private readonly metrics: ConsumerMetrics,
  ) {}

  onModuleInit() {
    void startRetryDispatcher(this.channel, {
      retryQueueName: this.config.retry,
      logger: this.logger,
      metrics: this.metrics,
    });

    void startEventConsumer(
      this.channel,
      {
        OrderConfirmed: async (event: DomainEvent) => {
          await this.notifications.handleOrderConfirmed(
            event.payload as OrderConfirmedPayload,
            event.correlationId,
            event.eventId,
          );
        },
        OrderFailed: async (event: DomainEvent) => {
          await this.notifications.handleOrderFailed(
            event.payload as OrderFailedPayload,
            event.correlationId,
            event.eventId,
          );
        },
      },
      {
        serviceName: 'notification-service',
        queueName: this.config.main,
        retryQueueName: this.config.retry,
        dlqQueueName: this.config.dlq,
        pool: this.pool,
        logger: this.logger,
        metrics: this.metrics,
      },
    );
  }

  async onModuleDestroy() {
    await this.channel.close();
    await closeRabbit();
  }
}
