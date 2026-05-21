import { Channel, ConsumeMessage } from 'amqplib';
import { Pool } from 'pg';
import {
  DomainEvent,
  EXCHANGE_DLX,
  EXCHANGE_EVENTS,
  EXCHANGE_RETRY,
  isStaleEvent,
  normalizeEvent,
} from './events';
import { ConsumerMetrics } from './consumer-metrics';
import { StructuredLogger } from './structured-logger';
import { CircuitBreaker } from './circuit-breaker';
import {
  getChaosConfig,
  maybeInjectDbLatency,
  shouldSimulateWorkerCrash,
} from './chaos-engine';
import { BackpressureMonitor } from './backpressure';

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
  circuitBreaker?: CircuitBreaker;
  backpressure?: BackpressureMonitor;
}

function parseEvent(msg: ConsumeMessage): DomainEvent {
  return normalizeEvent(JSON.parse(msg.content.toString()) as DomainEvent);
}

function getRetryCount(msg: ConsumeMessage): number {
  const headers = msg.properties.headers ?? {};
  return parseInt(String(headers['x-retry-count'] ?? 0), 10);
}

function computeBackoffMs(retryCount: number): number {
  const base = parseInt(process.env.RABBITMQ_BACKOFF_BASE_MS || '1000', 10);
  const exponential = base * Math.pow(2, Math.max(0, retryCount - 1));
  const jitter = Math.floor(Math.random() * base);
  return exponential + jitter;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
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

export async function getProcessedEventVersion(
  pool: Pool,
  eventId: string,
): Promise<number | null> {
  const result = await pool.query<{ event_version: number | null }>(
    `SELECT event_version FROM processed_events WHERE event_id = $1`,
    [eventId],
  );
  if (result.rowCount === 0) return null;
  return result.rows[0].event_version;
}

export async function markEventProcessed(
  pool: Pool,
  event: DomainEvent,
): Promise<void> {
  await pool.query(
    `INSERT INTO processed_events (event_id, event_type, event_version)
     VALUES ($1, $2, $3)
     ON CONFLICT (event_id) DO UPDATE SET
       event_version = GREATEST(processed_events.event_version, EXCLUDED.event_version)`,
    [event.eventId, event.eventType, event.version ?? 1],
  );
}

export function shouldSimulateRandomFailure(): boolean {
  const chaos = getChaosConfig();
  if (chaos.requestFailureRate > 0) {
    return Math.random() < chaos.requestFailureRate;
  }
  return process.env.SIMULATE_RANDOM_FAILURE === 'true' && Math.random() < 0.3;
}

export function getArtificialConsumerDelayMs(): number {
  return parseInt(process.env.ARTIFICIAL_CONSUMER_DELAY_MS || '0', 10);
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
      const backoffMs = computeBackoffMs(retryCount);

      options.logger.warn('Retry dispatcher waiting (exponential + jitter)', {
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
  const maxRetries =
    options.maxRetries ??
    parseInt(process.env.RABBITMQ_MAX_RETRIES || '5', 10);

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
          traceId: event.traceId,
          status: 'no_handler',
          eventType: event.eventType,
        });
        channel.ack(msg);
        return;
      }

      options.logger.log('Event received', {
        eventId: event.eventId,
        correlationId: event.correlationId,
        traceId: event.traceId,
        status: 'received',
        eventType: event.eventType,
        version: event.version,
      });

      try {
        if (options.backpressure) {
          const bp = await options.backpressure.evaluate(channel);
          if (bp.paused) {
            options.metrics.recordBackpressurePause();
            options.logger.warn('Backpressure throttle — delaying consume', {
              status: 'backpressure',
              mainDepth: bp.mainDepth,
              retryDepth: bp.retryDepth,
              throttleDelayMs: bp.throttleDelayMs,
            });
            await sleep(bp.throttleDelayMs);
          }
        }

        const already = await isEventProcessed(options.pool, event.eventId);
        if (already) {
          options.metrics.recordIdempotentSkip();
          options.logger.log('Idempotent skip — event already processed', {
            eventId: event.eventId,
            correlationId: event.correlationId,
            traceId: event.traceId,
            status: 'idempotent_skip',
          });
          channel.ack(msg);
          return;
        }

        const storedVersion = await getProcessedEventVersion(
          options.pool,
          event.eventId,
        );
        if (isStaleEvent(storedVersion, event.version ?? 1)) {
          options.metrics.recordOutOfOrderSkip();
          options.logger.warn('Out-of-order event skipped', {
            eventId: event.eventId,
            correlationId: event.correlationId,
            status: 'out_of_order',
            incomingVersion: event.version,
            storedVersion,
          });
          channel.ack(msg);
          return;
        }

        const delayMs = getArtificialConsumerDelayMs();
        if (delayMs > 0) {
          await sleep(delayMs);
        }

        if (shouldSimulateWorkerCrash()) {
          process.exit(1);
        }

        if (shouldSimulateRandomFailure()) {
          throw new Error('Simulated random failure (chaos / 30% chance)');
        }

        await maybeInjectDbLatency();

        const runHandler = () => handler(event);

        if (options.circuitBreaker) {
          await options.circuitBreaker.execute(runHandler);
        } else {
          await runHandler();
        }

        await markEventProcessed(options.pool, event);

        const latencyMs = Date.now() - start;
        options.metrics.recordProcessed(latencyMs);
        options.logger.log('Event processed', {
          eventId: event.eventId,
          correlationId: event.correlationId,
          traceId: event.traceId,
          status: 'processed',
          latencyMs,
        });

        channel.ack(msg);
      } catch (err) {
        const retryCount = getRetryCount(msg);
        options.metrics.recordFailed();

        options.logger.error('Event processing failed', {
          eventId: event!.eventId,
          correlationId: event!.correlationId,
          traceId: event!.traceId,
          status: 'failed',
          retryCount,
          error: (err as Error).message,
          circuitState: options.circuitBreaker?.getState(),
        });

        if (retryCount < maxRetries) {
          options.metrics.recordRetry();
          const nextRetry = retryCount + 1;
          const backoffMs = computeBackoffMs(nextRetry);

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

          options.logger.error('Message moved to DLQ (retry cap reached)', {
            eventId: event!.eventId,
            correlationId: event!.correlationId,
            status: 'dlq',
            maxRetries,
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

export async function getQueueStats(channel: Channel, queueName: string) {
  try {
    const info = await channel.checkQueue(queueName);
    return {
      depth: info.messageCount,
      consumers: info.consumerCount,
    };
  } catch {
    return { depth: -1, consumers: 0 };
  }
}
