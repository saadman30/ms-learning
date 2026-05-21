import { Injectable, Inject } from '@nestjs/common';
import { Pool } from 'pg';
import { PG_POOL } from '../../../shared/src/database.module';
import type { ReconciliationResult } from '../../../shared/src/reconciliation-runner';

@Injectable()
export class InventoryReconciliationService {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async releaseOrphanReservations(): Promise<ReconciliationResult> {
    const stale = await this.pool.query<{
      order_id: number;
      product_id: number;
      quantity: number;
    }>(
      `SELECT order_id, product_id, quantity FROM reservations
       WHERE created_at < NOW() - INTERVAL '15 minutes'
       LIMIT 10`,
    );

    let fixed = 0;
    for (const row of stale.rows) {
      const client = await this.pool.connect();
      try {
        await client.query('BEGIN');
        await client.query(
          `UPDATE inventory SET stock = stock + $1 WHERE id = $2`,
          [row.quantity, row.product_id],
        );
        await client.query(`DELETE FROM reservations WHERE order_id = $1`, [
          row.order_id,
        ]);
        await client.query('COMMIT');
        fixed++;
      } catch {
        await client.query('ROLLBACK');
      } finally {
        client.release();
      }
    }

    return {
      job: 'orphan_reservations',
      fixed,
      scanned: stale.rows.length,
    };
  }
}
