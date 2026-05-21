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
  InventoryRejectedPayload,
  InventoryReservedPayload,
} from '../../../shared/src/events';
import { PG_POOL, DatabaseModule } from '../../../shared/src/database.module';
import { OrdersService } from './orders.service';

export const RABBIT_CHANNEL = 'RABBIT_CHANNEL';
export const CONSUMER_METRICS = 'CONSUMER_METRICS';

@Global()
@Module({
  imports: [DatabaseModule.forRoot()],
  providers: [
    OrdersService,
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
    OrdersService,
    DatabaseModule,
  ],
})
export class RabbitModule implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new StructuredLogger('order-service');
  private readonly config = SERVICE_QUEUE_CONFIG['order-service'];

  constructor(
    private readonly orders: OrdersService,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(PG_POOL) private readonly pool: Pool,
    private readonly metrics: ConsumerMetrics,
  ) {}

  onModuleInit() {
    const getChannel = async () => this.channel;
    this.orders.getOutbox().startPublisher(getChannel);

    const handlers: Record<string, (e: DomainEvent) => Promise<void>> = {
      InventoryReserved: async (event) => {
        await this.orders.handleInventoryReserved(
          event.payload as InventoryReservedPayload,
          event.correlationId,
        );
      },
      InventoryRejected: async (event) => {
        await this.orders.handleInventoryRejected(
          event.payload as InventoryRejectedPayload,
          event.correlationId,
        );
      },
    };

    void startRetryDispatcher(this.channel, {
      retryQueueName: this.config.retry,
      logger: this.logger,
      metrics: this.metrics,
    });

    void startEventConsumer(this.channel, handlers, {
      serviceName: 'order-service',
      queueName: this.config.main,
      retryQueueName: this.config.retry,
      dlqQueueName: this.config.dlq,
      pool: this.pool,
      logger: this.logger,
      metrics: this.metrics,
    });
  }

  async onModuleDestroy() {
    this.orders.getOutbox().stopPublisher();
    await this.channel.close();
    await closeRabbit();
  }
}
