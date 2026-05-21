import {
  Injectable,
  Inject,
  NotFoundException,
} from '@nestjs/common';
import { Pool, PoolClient } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { createEvent } from '../../../shared/src/events';
import type {
  InventoryRejectedPayload,
  InventoryReservedPayload,
  OrderCreatedPayload,
} from '../../../shared/src/events';
import { OutboxService } from '../../../shared/src/outbox.service';
import { StructuredLogger } from '../../../shared/src/structured-logger';
import { CreateOrderDto } from './dto/create-order.dto';

export type OrderStatus =
  | 'PENDING'
  | 'INVENTORY_REQUESTED'
  | 'CONFIRMED'
  | 'FAILED'
  | 'CANCELLED';

@Injectable()
export class OrdersService {
  private readonly logger = new StructuredLogger('order-service');
  private readonly outbox: OutboxService;

  constructor(@Inject(PG_POOL) private readonly pool: Pool) {
    this.outbox = new OutboxService(this.pool, this.logger);
  }

  getOutbox(): OutboxService {
    return this.outbox;
  }

  async createOrder(
    dto: CreateOrderDto,
    correlationId: string,
    idempotencyKey?: string,
    traceId?: string,
  ) {
    const client = await this.pool.connect();

    try {
      if (idempotencyKey) {
        const existing = await this.findByIdempotencyKey(
          idempotencyKey,
          client,
        );
        if (existing) {
          return { ...existing, idempotentReplay: true };
        }
      }

      await client.query('BEGIN');

      const orderResult = await client.query<{ id: number }>(
        `INSERT INTO orders (product_id, quantity, status, correlation_id)
         VALUES ($1, $2, 'PENDING', $3)
         RETURNING id`,
        [dto.productId, dto.quantity, correlationId],
      );

      const orderId = orderResult.rows[0].id;

      if (idempotencyKey) {
        await client.query(
          `INSERT INTO idempotency_keys (key, order_id, product_id, quantity)
           VALUES ($1, $2, $3, $4)`,
          [idempotencyKey, orderId, dto.productId, dto.quantity],
        );
      }

      await client.query(
        `INSERT INTO saga_state (order_id, current_step, state)
         VALUES ($1, 'ORDER_CREATED', $2::jsonb)`,
        [
          orderId,
          JSON.stringify({ productId: dto.productId, quantity: dto.quantity }),
        ],
      );

      const event = createEvent<OrderCreatedPayload>(
        'OrderCreated',
        correlationId,
        { orderId, productId: dto.productId, quantity: dto.quantity },
        undefined,
        traceId,
      );

      await this.outbox.insert(client, event);

      await client.query(
        `UPDATE orders SET status = 'INVENTORY_REQUESTED', updated_at = NOW() WHERE id = $1`,
        [orderId],
      );

      await client.query(
        `UPDATE saga_state SET current_step = 'INVENTORY_REQUESTED', updated_at = NOW() WHERE order_id = $1`,
        [orderId],
      );

      await client.query('COMMIT');

      this.logger.log('Order created — saga started', {
        correlationId,
        traceId,
        eventId: event.eventId,
        status: 'INVENTORY_REQUESTED',
        orderId,
      });

      return {
        orderId,
        status: 'INVENTORY_REQUESTED' as OrderStatus,
        correlationId,
      };
    } catch (err) {
      await client.query('ROLLBACK');

      if ((err as { code?: string }).code === '23505' && idempotencyKey) {
        const replay = await this.findByIdempotencyKey(idempotencyKey);
        if (replay) return { ...replay, idempotentReplay: true };
      }

      throw err;
    } finally {
      client.release();
    }
  }

  async getOrder(orderId: number) {
    const result = await this.pool.query<{
      id: number;
      product_id: number;
      quantity: number;
      status: OrderStatus;
      correlation_id: string;
      created_at: Date;
      updated_at: Date;
    }>(
      `SELECT id, product_id, quantity, status, correlation_id, created_at, updated_at
       FROM orders WHERE id = $1`,
      [orderId],
    );

    if (result.rowCount === 0) {
      throw new NotFoundException(`Order ${orderId} not found`);
    }

    const saga = await this.pool.query<{ current_step: string; state: object }>(
      `SELECT current_step, state FROM saga_state WHERE order_id = $1`,
      [orderId],
    );

    return {
      ...result.rows[0],
      saga: saga.rows[0] ?? null,
    };
  }

  async handleInventoryReserved(
    payload: InventoryReservedPayload,
    correlationId: string,
  ) {
    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');

      const order = await client.query<{ status: string }>(
        `SELECT status FROM orders WHERE id = $1 FOR UPDATE`,
        [payload.orderId],
      );

      if (order.rowCount === 0) {
        await client.query('ROLLBACK');
        return;
      }

      if (order.rows[0].status === 'CONFIRMED') {
        await client.query('COMMIT');
        return;
      }

      await client.query(
        `UPDATE orders SET status = 'CONFIRMED', updated_at = NOW() WHERE id = $1`,
        [payload.orderId],
      );

      await client.query(
        `UPDATE saga_state SET current_step = 'CONFIRMED', state = state || $2::jsonb, updated_at = NOW()
         WHERE order_id = $1`,
        [
          payload.orderId,
          JSON.stringify({ remainingStock: payload.remainingStock }),
        ],
      );

      const event = createEvent(
        'OrderConfirmed',
        correlationId,
        {
          orderId: payload.orderId,
          productId: payload.productId,
          quantity: payload.quantity,
        },
      );

      await this.outbox.insert(client, event);
      await client.query('COMMIT');

      this.logger.log('Saga step: order confirmed', {
        correlationId,
        eventId: event.eventId,
        status: 'CONFIRMED',
        orderId: payload.orderId,
      });
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async handleInventoryRejected(
    payload: InventoryRejectedPayload,
    correlationId: string,
  ) {
    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');

      const order = await client.query<{ status: string }>(
        `SELECT status FROM orders WHERE id = $1 FOR UPDATE`,
        [payload.orderId],
      );

      if (order.rowCount === 0) {
        await client.query('ROLLBACK');
        return;
      }

      if (order.rows[0].status === 'FAILED') {
        await client.query('COMMIT');
        return;
      }

      await client.query(
        `UPDATE orders SET status = 'FAILED', updated_at = NOW() WHERE id = $1`,
        [payload.orderId],
      );

      await client.query(
        `UPDATE saga_state SET current_step = 'FAILED', state = state || $2::jsonb, updated_at = NOW()
         WHERE order_id = $1`,
        [payload.orderId, JSON.stringify({ reason: payload.reason })],
      );

      const event = createEvent(
        'OrderFailed',
        correlationId,
        {
          orderId: payload.orderId,
          productId: payload.productId,
          quantity: payload.quantity,
          reason: payload.reason,
        },
      );

      await this.outbox.insert(client, event);
      await client.query('COMMIT');

      this.logger.log('Saga step: order failed', {
        correlationId,
        eventId: event.eventId,
        status: 'FAILED',
        orderId: payload.orderId,
      });
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async getOrderStats() {
    const byStatus = await this.pool.query<{ status: string; count: string }>(
      `SELECT status, COUNT(*)::text AS count FROM orders GROUP BY status`,
    );
    const counts: Record<string, number> = {};
    for (const row of byStatus.rows) {
      counts[row.status] = parseInt(row.count, 10);
    }
    return counts;
  }

  private async findByIdempotencyKey(key: string, client?: PoolClient) {
    const q = client ?? this.pool;
    const result = await q.query<{ order_id: number }>(
      `SELECT order_id FROM idempotency_keys WHERE key = $1`,
      [key],
    );
    if (result.rowCount === 0 || !result.rows[0].order_id) return null;

    const order = await q.query<{ status: OrderStatus }>(
      `SELECT status FROM orders WHERE id = $1`,
      [result.rows[0].order_id],
    );

    return {
      orderId: result.rows[0].order_id,
      status: order.rows[0]?.status ?? 'PENDING',
    };
  }
}
