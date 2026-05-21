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
import { CircuitBreaker } from '../../../shared/src/circuit-breaker';
import { BackpressureMonitor } from '../../../shared/src/backpressure';
import { NotificationService } from './notification.service';

export const RABBIT_CHANNEL = 'RABBIT_CHANNEL';
export const CONSUMER_METRICS = 'CONSUMER_METRICS';
export const CONSUMER_CIRCUIT = 'CONSUMER_CIRCUIT';
export const BACKPRESSURE_MONITOR = 'BACKPRESSURE_MONITOR';

@Global()
@Module({
  imports: [DatabaseModule.forRoot()],
  providers: [
    NotificationService,
    ConsumerMetrics,
    { provide: CONSUMER_METRICS, useExisting: ConsumerMetrics },
    {
      provide: RABBIT_CHANNEL,
      useFactory: async () => createChannel(true),
    },
    {
      provide: CONSUMER_CIRCUIT,
      useFactory: () =>
        new CircuitBreaker({ name: 'notification-consumer' }),
    },
    {
      provide: BACKPRESSURE_MONITOR,
      useFactory: () => {
        const config = SERVICE_QUEUE_CONFIG['notification-service'];
        return new BackpressureMonitor({
          mainQueue: config.main,
          retryQueue: config.retry,
        });
      },
    },
  ],
  exports: [
    RABBIT_CHANNEL,
    CONSUMER_METRICS,
    CONSUMER_CIRCUIT,
    BACKPRESSURE_MONITOR,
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
    @Inject(CONSUMER_CIRCUIT) private readonly consumerBreaker: CircuitBreaker,
    @Inject(BACKPRESSURE_MONITOR)
    private readonly backpressure: BackpressureMonitor,
  ) {}

  onModuleInit() {
    this.metrics.setActiveConsumers(
      parseInt(process.env.RABBITMQ_PREFETCH || '5', 10),
    );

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
        circuitBreaker: this.consumerBreaker,
        backpressure: this.backpressure,
      },
    );
  }

  async onModuleDestroy() {
    await this.channel.close();
    await closeRabbit();
  }
}
