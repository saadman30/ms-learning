import { Pool } from 'pg';
import { Channel } from 'amqplib';
import {
  DomainEvent,
  EVENT_TYPE_TO_ROUTING,
  EventType,
  EXCHANGE_EVENTS,
} from './events';
import { StructuredLogger } from './structured-logger';
import { CircuitBreaker } from './circuit-breaker';
import { maybeInjectRabbitDelay } from './chaos-engine';

export interface OutboxRow {
  id: string;
  event_type: string;
  routing_key: string;
  payload: DomainEvent;
  correlation_id: string;
}

export class OutboxService {
  private interval: NodeJS.Timeout | null = null;
  private readonly publishBreaker = new CircuitBreaker({
    name: 'rabbitmq-publish',
    failureThreshold: parseInt(
      process.env.CIRCUIT_BREAKER_FAILURE_THRESHOLD || '5',
      10,
    ),
    openDurationMs: parseInt(
      process.env.CIRCUIT_BREAKER_OPEN_MS || '10000',
      10,
    ),
  });

  constructor(
    private readonly pool: Pool,
    private readonly logger: StructuredLogger,
    private readonly pollIntervalMs = parseInt(
      process.env.OUTBOX_POLL_INTERVAL_MS || '500',
      10,
    ),
  ) {}

  getPublishCircuitBreaker(): CircuitBreaker {
    return this.publishBreaker;
  }

  async insert(
    client: { query: Pool['query'] },
    event: DomainEvent,
  ): Promise<void> {
    const routingKey = EVENT_TYPE_TO_ROUTING[event.eventType as EventType];
    await client.query(
      `INSERT INTO outbox (event_type, routing_key, payload, correlation_id)
       VALUES ($1, $2, $3::jsonb, $4)`,
      [
        event.eventType,
        routingKey,
        JSON.stringify(event),
        event.correlationId,
      ],
    );
  }

  startPublisher(getChannel: () => Promise<Channel>): void {
    if (this.interval) return;

    this.interval = setInterval(() => {
      void this.publishPending(getChannel);
    }, this.pollIntervalMs);

    this.logger.log('Outbox publisher started', {
      status: 'started',
      pollIntervalMs: this.pollIntervalMs,
    });
  }

  stopPublisher(): void {
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = null;
    }
  }

  async publishPending(getChannel: () => Promise<Channel>): Promise<number> {
    let channel: Channel | null = null;
    try {
      channel = await getChannel();
    } catch (err) {
      this.logger.warn('Outbox publish skipped — RabbitMQ unavailable', {
        status: 'rabbitmq_down',
        error: (err as Error).message,
      });
      return 0;
    }

    const pending = await this.pool.query<OutboxRow>(
      `SELECT id, event_type, routing_key, payload, correlation_id
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY created_at ASC
       LIMIT 50`,
    );

    let published = 0;
    for (const row of pending.rows) {
      const event =
        typeof row.payload === 'string'
          ? (JSON.parse(row.payload) as DomainEvent)
          : row.payload;

      try {
        await this.publishBreaker.execute(async () => {
          await maybeInjectRabbitDelay();

          const ok = channel!.publish(
            EXCHANGE_EVENTS,
            row.routing_key,
            Buffer.from(JSON.stringify(event)),
            {
              persistent: true,
              contentType: 'application/json',
              headers: {
                eventId: event.eventId,
                correlationId: event.correlationId,
                traceId: event.traceId,
                eventType: event.eventType,
                version: event.version,
              },
            },
          );

          if (!ok) {
            this.logger.warn('Outbox channel buffer full', {
              eventId: event.eventId,
              correlationId: event.correlationId,
              traceId: event.traceId,
              status: 'backpressure',
            });
            throw new Error('RabbitMQ publish buffer full');
          }

          await this.pool.query(
            `UPDATE outbox SET published_at = NOW() WHERE id = $1`,
            [row.id],
          );
        });

        published++;

        this.logger.log('Event published from outbox', {
          eventId: event.eventId,
          correlationId: event.correlationId,
          traceId: event.traceId,
          status: 'published',
          eventType: event.eventType,
        });
      } catch (err) {
        this.logger.warn('Outbox publish blocked', {
          eventId: event.eventId,
          correlationId: event.correlationId,
          status: 'publish_blocked',
          error: (err as Error).message,
          circuit: this.publishBreaker.snapshot(),
        });
        break;
      }
    }

    return published;
  }

  async getBacklogCount(): Promise<number> {
    const result = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM outbox WHERE published_at IS NULL`,
    );
    return parseInt(result.rows[0]?.count ?? '0', 10);
  }
}
