import type { Channel } from 'amqplib';
import { EXCHANGE_DLX, EXCHANGE_EVENTS, EXCHANGE_RETRY } from './events';

export const QUEUES = {
  ORDER_SERVICE: 'order-service.events',
  ORDER_SERVICE_RETRY: 'order-service.events.retry',
  ORDER_SERVICE_DLQ: 'order-service.events.dlq',
  INVENTORY_SERVICE: 'inventory-service.events',
  INVENTORY_SERVICE_RETRY: 'inventory-service.events.retry',
  INVENTORY_SERVICE_DLQ: 'inventory-service.events.dlq',
  NOTIFICATION_SERVICE: 'notification-service.events',
  NOTIFICATION_SERVICE_RETRY: 'notification-service.events.retry',
  NOTIFICATION_SERVICE_DLQ: 'notification-service.events.dlq',
} as const;

export type ServiceQueueKey = keyof typeof QUEUES;

export interface ServiceQueueConfig {
  main: string;
  retry: string;
  dlq: string;
  bindings: string[];
}

export const SERVICE_QUEUE_CONFIG: Record<
  'order-service' | 'inventory-service' | 'notification-service',
  ServiceQueueConfig
> = {
  'order-service': {
    main: QUEUES.ORDER_SERVICE,
    retry: QUEUES.ORDER_SERVICE_RETRY,
    dlq: QUEUES.ORDER_SERVICE_DLQ,
    bindings: ['inventory.reserved', 'inventory.rejected'],
  },
  'inventory-service': {
    main: QUEUES.INVENTORY_SERVICE,
    retry: QUEUES.INVENTORY_SERVICE_RETRY,
    dlq: QUEUES.INVENTORY_SERVICE_DLQ,
    bindings: ['order.created'],
  },
  'notification-service': {
    main: QUEUES.NOTIFICATION_SERVICE,
    retry: QUEUES.NOTIFICATION_SERVICE_RETRY,
    dlq: QUEUES.NOTIFICATION_SERVICE_DLQ,
    bindings: ['order.confirmed', 'order.failed'],
  },
};

export async function declareTopology(channel: Channel): Promise<void> {
  await channel.assertExchange(EXCHANGE_EVENTS, 'topic', { durable: true });
  await channel.assertExchange(EXCHANGE_DLX, 'topic', { durable: true });
  await channel.assertExchange(EXCHANGE_RETRY, 'topic', { durable: true });

  for (const config of Object.values(SERVICE_QUEUE_CONFIG)) {
    await channel.assertQueue(config.dlq, { durable: true });
    await channel.bindQueue(config.dlq, EXCHANGE_DLX, config.main);

    // Retry queue: dispatcher republishes to main exchange with original routing key
    await channel.assertQueue(config.retry, { durable: true });
    await channel.bindQueue(config.retry, EXCHANGE_RETRY, config.main);

    await channel.assertQueue(config.main, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': EXCHANGE_DLX,
        'x-dead-letter-routing-key': config.main,
      },
    });

    for (const routingKey of config.bindings) {
      await channel.bindQueue(config.main, EXCHANGE_EVENTS, routingKey);
    }
  }
}
