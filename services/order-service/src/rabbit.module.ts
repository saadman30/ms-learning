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
import { CircuitBreaker } from '../../../shared/src/circuit-breaker';
import { BackpressureMonitor } from '../../../shared/src/backpressure';
import { ReconciliationRunner } from '../../../shared/src/reconciliation-runner';
import { OrdersService } from './orders.service';
import { OrderReconciliationService } from './reconciliation.service';

export const RABBIT_CHANNEL = 'RABBIT_CHANNEL';
export const CONSUMER_METRICS = 'CONSUMER_METRICS';
export const CONSUMER_CIRCUIT = 'CONSUMER_CIRCUIT';
export const BACKPRESSURE_MONITOR = 'BACKPRESSURE_MONITOR';

@Global()
@Module({
  imports: [DatabaseModule.forRoot()],
  providers: [
    OrdersService,
    OrderReconciliationService,
    ConsumerMetrics,
    {
      provide: CONSUMER_METRICS,
      useExisting: ConsumerMetrics,
    },
    {
      provide: RABBIT_CHANNEL,
      useFactory: async () => createChannel(true),
    },
    {
      provide: CONSUMER_CIRCUIT,
      useFactory: () =>
        new CircuitBreaker({ name: 'order-consumer' }),
    },
    {
      provide: BACKPRESSURE_MONITOR,
      useFactory: () => {
        const config = SERVICE_QUEUE_CONFIG['order-service'];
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
    OrdersService,
    OrderReconciliationService,
    DatabaseModule,
  ],
})
export class RabbitModule implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new StructuredLogger('order-service');
  private readonly config = SERVICE_QUEUE_CONFIG['order-service'];
  private reconciliation: ReconciliationRunner | null = null;

  constructor(
    private readonly orders: OrdersService,
    private readonly reconciliationService: OrderReconciliationService,
    @Inject(RABBIT_CHANNEL) private readonly channel: Channel,
    @Inject(PG_POOL) private readonly pool: Pool,
    private readonly metrics: ConsumerMetrics,
    @Inject(CONSUMER_CIRCUIT) private readonly consumerBreaker: CircuitBreaker,
    @Inject(BACKPRESSURE_MONITOR)
    private readonly backpressure: BackpressureMonitor,
  ) {}

  onModuleInit() {
    const instanceId = process.env.INSTANCE_ID || 'order-1';
    this.metrics.setActiveConsumers(
      parseInt(process.env.RABBITMQ_PREFETCH || '10', 10),
    );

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
      circuitBreaker: this.consumerBreaker,
      backpressure: this.backpressure,
    });

    this.reconciliation = new ReconciliationRunner(
      this.pool,
      this.logger,
      [
        () => this.reconciliationService.reconcileStuckOrders(),
        () => this.reconciliationService.reconcilePendingTooLong(),
      ],
    );
    this.reconciliation.start();

    this.logger.log('Order service instance ready', {
      status: 'ready',
      instanceId,
    });
  }

  async onModuleDestroy() {
    this.reconciliation?.stop();
    this.orders.getOutbox().stopPublisher();
    await this.channel.close();
    await closeRabbit();
  }

}
