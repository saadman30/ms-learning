import { Injectable, Inject } from '@nestjs/common';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import { createEvent } from '../../../shared/src/events';
import type { ReconciliationResult } from '../../../shared/src/reconciliation-runner';
import { OrdersService } from './orders.service';

@Injectable()
export class OrderReconciliationService {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    private readonly orders: OrdersService,
  ) {}

  async reconcileStuckOrders(): Promise<ReconciliationResult> {
    const stuck = await this.pool.query<{
      id: number;
      correlation_id: string;
      product_id: number;
      quantity: number;
    }>(
      `SELECT id, correlation_id, product_id, quantity FROM orders
       WHERE status = 'INVENTORY_REQUESTED'
         AND updated_at < NOW() - INTERVAL '2 minutes'
       LIMIT 20`,
    );

    let fixed = 0;
    for (const row of stuck.rows) {
      const client = await this.pool.connect();
      try {
        await client.query('BEGIN');
        const event = createEvent(
          'OrderCreated',
          row.correlation_id,
          {
            orderId: row.id,
            productId: row.product_id,
            quantity: row.quantity,
          },
        );
        await this.orders.getOutbox().insert(client, event);
        await client.query('COMMIT');
        fixed++;
      } catch {
        await client.query('ROLLBACK');
      } finally {
        client.release();
      }
    }

    return {
      job: 'stuck_inventory_requested',
      fixed,
      scanned: stuck.rows.length,
    };
  }

  async reconcilePendingTooLong(): Promise<ReconciliationResult> {
    const result = await this.pool.query(
      `UPDATE orders SET status = 'FAILED', updated_at = NOW()
       WHERE status = 'PENDING' AND created_at < NOW() - INTERVAL '5 minutes'
       RETURNING id`,
    );
    return {
      job: 'stale_pending',
      fixed: result.rowCount ?? 0,
      scanned: result.rowCount ?? 0,
    };
  }
}
