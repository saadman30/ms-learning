import { Pool } from 'pg';
import { Channel } from 'amqplib';
import {
  DomainEvent,
  EVENT_TYPE_TO_ROUTING,
  EventType,
  EXCHANGE_EVENTS,
} from './events';
import { StructuredLogger } from './structured-logger';

export interface OutboxRow {
  id: string;
  event_type: string;
  routing_key: string;
  payload: DomainEvent;
  correlation_id: string;
}

export class OutboxService {
  private interval: NodeJS.Timeout | null = null;

  constructor(
    private readonly pool: Pool,
    private readonly logger: StructuredLogger,
    private readonly pollIntervalMs = parseInt(
      process.env.OUTBOX_POLL_INTERVAL_MS || '500',
      10,
    ),
  ) {}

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

      const ok = channel.publish(
        EXCHANGE_EVENTS,
        row.routing_key,
        Buffer.from(JSON.stringify(event)),
        {
          persistent: true,
          contentType: 'application/json',
          headers: {
            eventId: event.eventId,
            correlationId: event.correlationId,
            eventType: event.eventType,
          },
        },
      );

      if (!ok) {
        this.logger.warn('Outbox channel buffer full', {
          eventId: event.eventId,
          correlationId: event.correlationId,
          status: 'backpressure',
        });
        break;
      }

      await this.pool.query(
        `UPDATE outbox SET published_at = NOW() WHERE id = $1`,
        [row.id],
      );
      published++;

      this.logger.log('Event published from outbox', {
        eventId: event.eventId,
        correlationId: event.correlationId,
        status: 'published',
        eventType: event.eventType,
      });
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
