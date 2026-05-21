import { Injectable, Inject } from '@nestjs/common';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import type {
  OrderConfirmedPayload,
  OrderFailedPayload,
} from '../../../shared/src/events';
import { StructuredLogger } from '../../../shared/src/structured-logger';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

@Injectable()
export class NotificationService {
  private readonly logger = new StructuredLogger('notification-service');
  private readonly simulateDelayMs = parseInt(
    process.env.NOTIFICATION_DELAY_MS || '500',
    10,
  );

  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async handleOrderConfirmed(
    payload: OrderConfirmedPayload,
    correlationId: string,
    eventId: string,
  ) {
    await sleep(this.simulateDelayMs);

    const message = `Email: Order #${payload.orderId} confirmed (${payload.quantity}x product ${payload.productId})`;

    await this.pool.query(
      `INSERT INTO notifications (order_id, channel, event_type, correlation_id, message)
       VALUES ($1, 'email', 'OrderConfirmed', $2, $3)`,
      [payload.orderId, correlationId, message],
    );

    this.logger.log('Notification sent', {
      eventId,
      correlationId,
      status: 'sent',
      channel: 'email',
      orderId: payload.orderId,
    });
  }

  async handleOrderFailed(
    payload: OrderFailedPayload,
    correlationId: string,
    eventId: string,
  ) {
    await sleep(this.simulateDelayMs);

    const message = `SMS: Order #${payload.orderId} failed — ${payload.reason}`;

    await this.pool.query(
      `INSERT INTO notifications (order_id, channel, event_type, correlation_id, message)
       VALUES ($1, 'sms', 'OrderFailed', $2, $3)`,
      [payload.orderId, correlationId, message],
    );

    this.logger.log('Notification sent', {
      eventId,
      correlationId,
      status: 'sent',
      channel: 'sms',
      orderId: payload.orderId,
    });
  }

  async getNotificationStats() {
    const total = await this.pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM notifications`,
    );
    const recent = await this.pool.query(
      `SELECT order_id, channel, event_type, message, sent_at
       FROM notifications ORDER BY sent_at DESC LIMIT 10`,
    );
    return {
      total: parseInt(total.rows[0].count, 10),
      recent: recent.rows,
    };
  }
}
