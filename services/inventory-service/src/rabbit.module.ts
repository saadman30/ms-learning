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
import type { DomainEvent, OrderCreatedPayload } from '../../../shared/src/events';
import { PG_POOL, DatabaseModule } from '../../../shared/src/database.module';
import { InventoryService } from './inventory.service';

export const RABBIT_CHANNEL = 'RABBIT_CHANNEL';
export const CONSUMER_METRICS = 'CONSUMER_METRICS';

@Global()
@Module({
  imports: [DatabaseModule.forRoot()],
  providers: [
    InventoryService,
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
    InventoryService,
    DatabaseModule,
  ],
})
export class RabbitModule implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new StructuredLogger('inventory-service');
  private readonly config = SERVICE_QUEUE_CONFIG['inventory-service'];

  constructor(
    private readonly inventory: InventoryService,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(PG_POOL) private readonly pool: Pool,
    private readonly metrics: ConsumerMetrics,
  ) {}

  onModuleInit() {
    this.inventory.getOutbox().startPublisher(async () => this.channel);

    void startRetryDispatcher(this.channel, {
      retryQueueName: this.config.retry,
      logger: this.logger,
      metrics: this.metrics,
    });

    void startEventConsumer(
      this.channel,
      {
        OrderCreated: async (event: DomainEvent) => {
          await this.inventory.handleOrderCreated(
            event.payload as OrderCreatedPayload,
            event.correlationId,
          );
        },
      },
      {
        serviceName: 'inventory-service',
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
    this.inventory.getOutbox().stopPublisher();
    await this.channel.close();
    await closeRabbit();
  }
}
