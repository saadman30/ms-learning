import { Channel, ConsumeMessage } from 'amqplib';
import { Pool } from 'pg';
import { DomainEvent, EXCHANGE_DLX, EXCHANGE_EVENTS, EXCHANGE_RETRY } from './events';
import { ConsumerMetrics } from './consumer-metrics';
import { StructuredLogger } from './structured-logger';

export type EventHandler = (event: DomainEvent) => Promise<void>;

export interface EventConsumerOptions {
  serviceName: string;
  queueName: string;
  retryQueueName: string;
  dlqQueueName: string;
  pool: Pool;
  logger: StructuredLogger;
  metrics: ConsumerMetrics;
  maxRetries?: number;
}

function parseEvent(msg: ConsumeMessage): DomainEvent {
  return JSON.parse(msg.content.toString()) as DomainEvent;
}

function getRetryCount(msg: ConsumeMessage): number {
  const headers = msg.properties.headers ?? {};
  return parseInt(String(headers['x-retry-count'] ?? 0), 10);
}

export async function isEventProcessed(
  pool: Pool,
  eventId: string,
): Promise<boolean> {
  const result = await pool.query(
    `SELECT 1 FROM processed_events WHERE event_id = $1`,
    [eventId],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function markEventProcessed(
  pool: Pool,
  event: DomainEvent,
): Promise<void> {
  await pool.query(
    `INSERT INTO processed_events (event_id, event_type)
     VALUES ($1, $2)
     ON CONFLICT (event_id) DO NOTHING`,
    [event.eventId, event.eventType],
  );
}

export function shouldSimulateRandomFailure(): boolean {
  return process.env.SIMULATE_RANDOM_FAILURE === 'true';
}

export function getArtificialConsumerDelayMs(): number {
  return parseInt(process.env.ARTIFICIAL_CONSUMER_DELAY_MS || '0', 10);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function startRetryDispatcher(
  channel: Channel,
  options: Pick<EventConsumerOptions, 'retryQueueName' | 'logger' | 'metrics'>,
): Promise<void> {
  await channel.consume(options.retryQueueName, (msg) => {
    if (!msg) return;

    void (async () => {
      const retryCount = getRetryCount(msg);
      const routingKey =
        (msg.properties.headers?.['x-original-routing-key'] as string) ||
        msg.fields.routingKey;
      const backoffMs =
        parseInt(process.env.RABBITMQ_BACKOFF_BASE_MS || '1000', 10) *
        Math.pow(2, Math.max(0, retryCount - 1));

      options.logger.warn('Retry dispatcher waiting', {
        status: 'retry_wait',
        routingKey,
        retryCount,
        backoffMs,
      });

      await sleep(backoffMs);

      channel.publish(EXCHANGE_EVENTS, routingKey, msg.content, {
        persistent: true,
        contentType: 'application/json',
        headers: {
          ...msg.properties.headers,
          'x-retry-count': retryCount,
        },
      });

      channel.ack(msg);
    })();
  });
}

export async function startEventConsumer(
  channel: Channel,
  handlers: Record<string, EventHandler>,
  options: EventConsumerOptions,
): Promise<void> {
  const maxRetries = options.maxRetries ?? parseInt(
    process.env.RABBITMQ_MAX_RETRIES || '3',
    10,
  );

  await channel.consume(options.queueName, (msg) => {
    if (!msg) return;

    void (async () => {
      const start = Date.now();
      let event: DomainEvent;

      try {
        event = parseEvent(msg);
      } catch (err) {
        options.logger.error('Invalid message JSON', {
          status: 'parse_error',
          error: (err as Error).message,
        });
        channel.nack(msg, false, false);
        return;
      }

      const handler = handlers[event.eventType];
      if (!handler) {
        options.logger.warn('No handler for event type', {
          eventId: event.eventId,
          correlationId: event.correlationId,
          status: 'no_handler',
          eventType: event.eventType,
        });
        channel.ack(msg);
        return;
      }

      options.logger.log('Event received', {
        eventId: event.eventId,
        correlationId: event.correlationId,
        status: 'received',
        eventType: event.eventType,
      });

      try {
        const already = await isEventProcessed(options.pool, event.eventId);
        if (already) {
          options.metrics.recordIdempotentSkip();
          options.logger.log('Idempotent skip — event already processed', {
            eventId: event.eventId,
            correlationId: event.correlationId,
            status: 'idempotent_skip',
          });
          channel.ack(msg);
          return;
        }

        const delayMs = getArtificialConsumerDelayMs();
        if (delayMs > 0) {
          await sleep(delayMs);
        }

        if (shouldSimulateRandomFailure() && Math.random() < 0.3) {
          throw new Error('Simulated random failure (30% chance)');
        }

        await handler(event);
        await markEventProcessed(options.pool, event);

        options.metrics.recordProcessed(Date.now() - start);
        options.logger.log('Event processed', {
          eventId: event.eventId,
          correlationId: event.correlationId,
          status: 'processed',
          durationMs: Date.now() - start,
        });

        channel.ack(msg);
      } catch (err) {
        const retryCount = getRetryCount(msg);
        options.metrics.recordFailed();

        options.logger.error('Event processing failed', {
          eventId: event!.eventId,
          correlationId: event!.correlationId,
          status: 'failed',
          retryCount,
          error: (err as Error).message,
        });

        if (retryCount < maxRetries) {
          options.metrics.recordRetry();
          const nextRetry = retryCount + 1;
          const backoffMs =
            parseInt(process.env.RABBITMQ_BACKOFF_BASE_MS || '1000', 10) *
            Math.pow(2, retryCount);

          channel.publish(EXCHANGE_RETRY, options.queueName, msg.content, {
            persistent: true,
            headers: {
              ...msg.properties.headers,
              'x-retry-count': nextRetry,
              'x-original-routing-key': msg.fields.routingKey,
            },
          });

          options.logger.warn('Message sent to retry queue', {
            eventId: event!.eventId,
            correlationId: event!.correlationId,
            status: 'retry',
            retryCount: nextRetry,
            backoffMs,
          });

          channel.ack(msg);
        } else {
          options.metrics.recordDlq();
          channel.publish(EXCHANGE_DLX, options.queueName, msg.content, {
            persistent: true,
            headers: {
              ...msg.properties.headers,
              'x-dead-letter-reason': (err as Error).message,
            },
          });

          options.logger.error('Message moved to DLQ', {
            eventId: event!.eventId,
            correlationId: event!.correlationId,
            status: 'dlq',
          });

          channel.ack(msg);
        }
      }
    })();
  });

  options.logger.log('Consumer listening', {
    status: 'listening',
    queueName: options.queueName,
  });
}

export async function getQueueDepth(
  channel: Channel,
  queueName: string,
): Promise<number> {
  try {
    const { messageCount } = await channel.checkQueue(queueName);
    return messageCount;
  } catch {
    return -1;
  }
}
