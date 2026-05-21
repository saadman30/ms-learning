import { Body, Controller, Get, Post } from '@nestjs/common';
import { DatabaseService } from '../database/database.service';
import { OrdersService } from '../orders/orders.service';

@Controller('debug')
export class DebugController {
  constructor(
    private readonly db: DatabaseService,
    private readonly orders: OrdersService,
  ) {}

  @Get('pg_locks')
  async pgLocks(): Promise<{ locks: Record<string, unknown>[] }> {
    const result = await this.db.query(`
      SELECT
        l.locktype,
        l.mode,
        l.granted,
        l.relation::regclass AS relation,
        a.pid,
        a.state,
        a.wait_event_type,
        a.wait_event,
        LEFT(a.query, 120) AS query_snippet
      FROM pg_locks l
      LEFT JOIN pg_stat_activity a ON l.pid = a.pid
      WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
      ORDER BY l.granted, l.pid
    `);
    return { locks: result.rows };
  }

  @Get('pg_stat_activity')
  async pgStatActivity(): Promise<{ activity: Record<string, unknown>[] }> {
    const result = await this.db.query(`
      SELECT
        pid,
        state,
        wait_event_type,
        wait_event,
        query_start,
        state_change,
        LEFT(query, 200) AS query
      FROM pg_stat_activity
      WHERE datname = current_database()
        AND pid <> pg_backend_pid()
      ORDER BY query_start NULLS LAST
    `);
    return { activity: result.rows };
  }

  /** Reset product stock between experiments */
  @Post('reset-inventory')
  resetInventory(
    @Body() body: { product_id: number; stock?: number },
  ) {
    const stock = body.stock ?? 100;
    return this.orders.resetInventory(body.product_id, stock);
  }
}
