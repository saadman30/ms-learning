import { Injectable, Inject } from '@nestjs/common';
import { Pool, PoolClient } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import {
  createEvent,
  OrderCreatedPayload,
} from '../../../shared/src/events';
import { OutboxService } from '../../../shared/src/outbox.service';
import { StructuredLogger } from '../../../shared/src/structured-logger';

@Injectable()
export class InventoryService {
  private readonly logger = new StructuredLogger('inventory-service');
  private readonly outbox: OutboxService;

  constructor(@Inject(PG_POOL) private readonly pool: Pool) {
    this.outbox = new OutboxService(this.pool, this.logger);
  }

  getOutbox(): OutboxService {
    return this.outbox;
  }

  async handleOrderCreated(
    payload: OrderCreatedPayload,
    correlationId: string,
  ): Promise<void> {
    const client = await this.pool.connect();

    try {
      await client.query('BEGIN');

      const existingReservation = await client.query<{ quantity: number }>(
        `SELECT quantity FROM reservations WHERE order_id = $1`,
        [payload.orderId],
      );

      if ((existingReservation.rowCount ?? 0) > 0) {
        const inv = await client.query<{ stock: number }>(
          `SELECT stock FROM inventory WHERE id = $1`,
          [payload.productId],
        );
        const event = createEvent(
          'InventoryReserved',
          correlationId,
          {
            orderId: payload.orderId,
            productId: payload.productId,
            quantity: payload.quantity,
            remainingStock: inv.rows[0]?.stock ?? 0,
          },
        );
        await this.outbox.insert(client, event);
        await client.query('COMMIT');
        this.logger.log('Duplicate OrderCreated — reservation exists, re-emitting reserved', {
          correlationId,
          status: 'idempotent_order',
          orderId: payload.orderId,
        });
        return;
      }

      const inv = await client.query<{ id: number; stock: number }>(
        `SELECT id, stock FROM inventory WHERE id = $1 FOR UPDATE`,
        [payload.productId],
      );

      if (inv.rowCount === 0) {
        await this.publishRejected(
          client,
          payload,
          correlationId,
          `Product ${payload.productId} not found`,
        );
        await client.query('COMMIT');
        return;
      }

      const stock = inv.rows[0].stock;

      if (stock < payload.quantity) {
        await this.publishRejected(
          client,
          payload,
          correlationId,
          `Insufficient stock: have ${stock}, need ${payload.quantity}`,
        );
        await client.query('COMMIT');
        return;
      }

      await client.query(
        `UPDATE inventory SET stock = stock - $1 WHERE id = $2`,
        [payload.quantity, payload.productId],
      );

      await client.query(
        `INSERT INTO reservations (order_id, product_id, quantity)
         VALUES ($1, $2, $3)
         ON CONFLICT (order_id) DO NOTHING`,
        [payload.orderId, payload.productId, payload.quantity],
      );

      const remaining = stock - payload.quantity;

      const event = createEvent(
        'InventoryReserved',
        correlationId,
        {
          orderId: payload.orderId,
          productId: payload.productId,
          quantity: payload.quantity,
          remainingStock: remaining,
        },
      );

      await this.outbox.insert(client, event);
      await client.query('COMMIT');

      this.logger.log('Inventory reserved', {
        correlationId,
        eventId: event.eventId,
        status: 'reserved',
        orderId: payload.orderId,
        remainingStock: remaining,
      });
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  private async publishRejected(
    client: PoolClient,
    payload: OrderCreatedPayload,
    correlationId: string,
    reason: string,
  ) {
    const event = createEvent(
      'InventoryRejected',
      correlationId,
      {
        orderId: payload.orderId,
        productId: payload.productId,
        quantity: payload.quantity,
        reason,
      },
    );

    await this.outbox.insert(client, event);

    this.logger.log('Inventory rejected', {
      correlationId,
      eventId: event.eventId,
      status: 'rejected',
      orderId: payload.orderId,
      reason,
    });
  }

  async getInventoryState() {
    const result = await this.pool.query<{
      id: number;
      product_name: string;
      stock: number;
    }>('SELECT id, product_name, stock FROM inventory ORDER BY id');
    return result.rows;
  }

  async resetInventory(productId: number, stock: number) {
    await this.pool.query('UPDATE inventory SET stock = $1 WHERE id = $2', [
      stock,
      productId,
    ]);
    return { product_id: productId, stock };
  }
}
