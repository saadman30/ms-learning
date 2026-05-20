import {
  BadRequestException,
  ConflictException,
  Injectable,
  Logger,
  NotFoundException,
} from '@nestjs/common';
import { PoolClient } from 'pg';
import { DatabaseService } from '../database/database.service';
import { MetricsService } from '../metrics/metrics.service';
import { OrdersQueueService } from '../queue/orders-queue.service';
import type { OrderStatus } from '../queue/order-job.types';
import { CreateOrderDto } from './dto/create-order.dto';

export interface AsyncOrderResult {
  orderId: number;
  status: OrderStatus;
  idempotentReplay?: boolean;
}

export interface SyncOrderResult {
  order_id: number;
  product_id: number;
  quantity: number;
  remaining_stock: number;
  status: OrderStatus;
  idempotent_replay?: boolean;
}

@Injectable()
export class OrdersService {
  private readonly logger = new Logger(OrdersService.name);
  private readonly artificialTxDelay =
    process.env.ARTIFICIAL_TX_DELAY === 'true';

  constructor(
    private readonly db: DatabaseService,
    private readonly metrics: MetricsService,
    private readonly ordersQueue: OrdersQueueService,
  ) {}

  /**
   * ASYNC (Phase 2): Create PENDING order + enqueue — request returns immediately.
   * Inventory is NOT touched in the request path.
   */
  async createOrderAsync(
    dto: CreateOrderDto,
    idempotencyKey?: string,
  ): Promise<AsyncOrderResult> {
    const start = Date.now();
    let success = false;
    const client = await this.db.getClient();

    try {
      if (idempotencyKey) {
        const existing = await this.findIdempotentOrderAsync(
          idempotencyKey,
          client,
        );
        if (existing) {
          success = true;
          this.logger.log(
            JSON.stringify({
              event: 'idempotent_replay',
              orderId: existing.orderId,
              durationMs: Date.now() - start,
            }),
          );
          return { ...existing, idempotentReplay: true };
        }
      }

      const productCheck = await this.db.query<{ id: number }>(
        'SELECT id FROM inventory WHERE id = $1',
        [dto.productId],
        client,
      );

      if (productCheck.rowCount === 0) {
        throw new NotFoundException(`Product ${dto.productId} not found`);
      }

      await client.query('BEGIN');

      const orderResult = await this.db.query<{ id: number }>(
        `INSERT INTO orders (product_id, quantity, status)
         VALUES ($1, $2, 'PENDING')
         RETURNING id`,
        [dto.productId, dto.quantity],
        client,
      );

      const orderId = orderResult.rows[0].id;

      if (idempotencyKey) {
        await this.db.query(
          `INSERT INTO idempotency_keys (key, order_id, product_id, quantity)
           VALUES ($1, $2, $3, $4)`,
          [idempotencyKey, orderId, dto.productId, dto.quantity],
          client,
        );
      }

      await client.query('COMMIT');

      const enqueueStart = Date.now();
      await this.ordersQueue.enqueueProcessOrder({
        orderId,
        productId: dto.productId,
        quantity: dto.quantity,
      });

      const durationMs = Date.now() - start;
      this.logger.log(
        JSON.stringify({
          event: 'request_completed',
          orderId,
          status: 'PENDING',
          enqueueMs: Date.now() - enqueueStart,
          durationMs,
        }),
      );

      success = true;
      return { orderId, status: 'PENDING' };
    } catch (err) {
      try {
        await client.query('ROLLBACK');
      } catch {
        /* ignore */
      }

      if (
        err instanceof BadRequestException ||
        err instanceof NotFoundException
      ) {
        throw err;
      }

      if ((err as { code?: string }).code === '23505' && idempotencyKey) {
        const replay = await this.findIdempotentOrderAsync(idempotencyKey);
        if (replay) {
          return { ...replay, idempotentReplay: true };
        }
      }

      throw err;
    } finally {
      try {
        client.release();
      } catch {
        /* may already be released */
      }
      this.metrics.record({
        success,
        durationMs: Date.now() - start,
        endpoint: 'async',
      });
    }
  }

  /**
   * SYNC (Phase 1 comparison): Full transaction in request — blocks until done.
   */
  async createOrderSync(
    dto: CreateOrderDto,
    idempotencyKey?: string,
  ): Promise<SyncOrderResult> {
    const start = Date.now();
    let success = false;
    const client = await this.db.getClient();

    try {
      if (idempotencyKey) {
        const existing = await this.findIdempotentOrderSync(
          idempotencyKey,
          client,
        );
        if (existing) {
          success = true;
          return { ...existing, idempotent_replay: true };
        }
      }

      await client.query('BEGIN');
      this.logger.log(
        `[sync] transaction start productId=${dto.productId}`,
      );

      const lockStart = Date.now();
      const invResult = await this.db.query<{ id: number; stock: number }>(
        `SELECT id, stock FROM inventory WHERE id = $1 FOR UPDATE`,
        [dto.productId],
        client,
      );

      if (invResult.rowCount === 0) {
        await client.query('ROLLBACK');
        throw new NotFoundException(`Product ${dto.productId} not found`);
      }

      this.logger.log(
        `[sync] lock acquired (${Date.now() - lockStart}ms) productId=${dto.productId}`,
      );

      const stock = invResult.rows[0].stock;

      if (stock < dto.quantity) {
        await client.query('ROLLBACK');
        throw new BadRequestException(
          `Insufficient stock: have ${stock}, need ${dto.quantity}`,
        );
      }

      if (this.artificialTxDelay) {
        this.logger.log('[sync] artificial delay pg_sleep(1)');
        await this.db.query('SELECT pg_sleep(1)', [], client);
      }

      const orderResult = await this.db.query<{ id: number }>(
        `INSERT INTO orders (product_id, quantity, status)
         VALUES ($1, $2, 'COMPLETED')
         RETURNING id`,
        [dto.productId, dto.quantity],
        client,
      );

      const updateResult = await this.db.query<{ stock: number }>(
        `UPDATE inventory SET stock = stock - $1 WHERE id = $2 RETURNING stock`,
        [dto.quantity, dto.productId],
        client,
      );

      const orderId = orderResult.rows[0].id;

      if (idempotencyKey) {
        await this.db.query(
          `INSERT INTO idempotency_keys (key, order_id, product_id, quantity)
           VALUES ($1, $2, $3, $4)`,
          [idempotencyKey, orderId, dto.productId, dto.quantity],
          client,
        );
      }

      await client.query('COMMIT');
      this.logger.log(`[sync] commit (${Date.now() - start}ms total)`);

      success = true;
      return {
        order_id: orderId,
        product_id: dto.productId,
        quantity: dto.quantity,
        remaining_stock: updateResult.rows[0].stock,
        status: 'COMPLETED',
      };
    } catch (err) {
      try {
        await client.query('ROLLBACK');
        this.logger.log(`[sync] rollback (${Date.now() - start}ms)`);
      } catch {
        /* ignore */
      }

      if (
        err instanceof BadRequestException ||
        err instanceof NotFoundException
      ) {
        throw err;
      }

      if ((err as { code?: string }).code === '23505' && idempotencyKey) {
        const replay = await this.findIdempotentOrderSync(idempotencyKey);
        if (replay) {
          return { ...replay, idempotent_replay: true };
        }
      }

      throw err;
    } finally {
      client.release();
      this.metrics.record({
        success,
        durationMs: Date.now() - start,
        endpoint: 'sync',
      });
    }
  }

  /**
   * BROKEN: No transaction, no row lock (concurrency learning).
   */
  async createOrderUnsafe(dto: CreateOrderDto): Promise<SyncOrderResult> {
    const start = Date.now();
    let success = false;

    try {
      const stockResult = await this.db.query<{ stock: number }>(
        'SELECT stock FROM inventory WHERE id = $1',
        [dto.productId],
      );

      if (stockResult.rowCount === 0) {
        throw new NotFoundException(`Product ${dto.productId} not found`);
      }

      const stock = stockResult.rows[0].stock;

      if (stock <= dto.quantity) {
        throw new BadRequestException(
          `Insufficient stock: have ${stock}, need ${dto.quantity}`,
        );
      }

      const orderResult = await this.db.query<{ id: number }>(
        `INSERT INTO orders (product_id, quantity, status)
         VALUES ($1, $2, 'COMPLETED')
         RETURNING id`,
        [dto.productId, dto.quantity],
      );

      const updateResult = await this.db.query<{ stock: number }>(
        `UPDATE inventory SET stock = stock - $1 WHERE id = $2 RETURNING stock`,
        [dto.quantity, dto.productId],
      );

      success = true;
      return {
        order_id: orderResult.rows[0].id,
        product_id: dto.productId,
        quantity: dto.quantity,
        remaining_stock: updateResult.rows[0].stock,
        status: 'COMPLETED',
      };
    } catch (err) {
      if (
        err instanceof BadRequestException ||
        err instanceof NotFoundException
      ) {
        throw err;
      }
      if ((err as { code?: string }).code === '23514') {
        throw new ConflictException('Stock constraint violated (oversell)');
      }
      throw err;
    } finally {
      this.metrics.record({
        success,
        durationMs: Date.now() - start,
        endpoint: 'unsafe',
      });
    }
  }

  private async findIdempotentOrderAsync(
    key: string,
    client?: PoolClient,
  ): Promise<AsyncOrderResult | null> {
    const result = await this.db.query<{
      order_id: number;
    }>(
      `SELECT order_id FROM idempotency_keys WHERE key = $1`,
      [key],
      client,
    );

    if (result.rowCount === 0 || !result.rows[0].order_id) {
      return null;
    }

    const orderId = result.rows[0].order_id;
    const statusResult = await this.db.query<{ status: OrderStatus }>(
      'SELECT status FROM orders WHERE id = $1',
      [orderId],
      client,
    );

    return {
      orderId,
      status: statusResult.rows[0]?.status ?? 'PENDING',
    };
  }

  private async findIdempotentOrderSync(
    key: string,
    client?: PoolClient,
  ): Promise<SyncOrderResult | null> {
    const result = await this.db.query<{
      order_id: number;
      product_id: number;
      quantity: number;
    }>(
      `SELECT order_id, product_id, quantity FROM idempotency_keys WHERE key = $1`,
      [key],
      client,
    );

    if (result.rowCount === 0 || !result.rows[0].order_id) {
      return null;
    }

    const row = result.rows[0];
    const stockResult = await this.db.query<{ stock: number }>(
      'SELECT stock FROM inventory WHERE id = $1',
      [row.product_id],
      client,
    );

    const statusResult = await this.db.query<{ status: OrderStatus }>(
      'SELECT status FROM orders WHERE id = $1',
      [row.order_id],
      client,
    );

    return {
      order_id: row.order_id,
      product_id: row.product_id,
      quantity: row.quantity,
      remaining_stock: stockResult.rows[0]?.stock ?? 0,
      status: statusResult.rows[0]?.status ?? 'COMPLETED',
    };
  }

  async getInventoryState() {
    const result = await this.db.query<{
      id: number;
      product_name: string;
      stock: number;
    }>('SELECT id, product_name, stock FROM inventory ORDER BY id');
    return result.rows;
  }

  async getOrderStats() {
    const orders = await this.db.query<{ count: string }>(
      'SELECT COUNT(*)::text AS count FROM orders',
    );
    const sumQty = await this.db.query<{ total: string | null }>(
      'SELECT COALESCE(SUM(quantity), 0)::text AS total FROM orders',
    );
    const byStatus = await this.db.query<{ status: string; count: string }>(
      `SELECT status, COUNT(*)::text AS count FROM orders GROUP BY status ORDER BY status`,
    );

    const statusCounts: Record<string, number> = {};
    for (const row of byStatus.rows) {
      statusCounts[row.status] = parseInt(row.count, 10);
    }

    return {
      order_count: parseInt(orders.rows[0].count, 10),
      total_quantity_ordered: parseInt(sumQty.rows[0].total ?? '0', 10),
      by_status: statusCounts,
      pending_orders: statusCounts.PENDING ?? 0,
    };
  }

  async getJobLogStats() {
    const retries = await this.db.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM job_logs WHERE event = 'retry_triggered'`,
    );
    const completed = await this.db.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM job_logs WHERE event = 'completed'`,
    );
    const avgDuration = await this.db.query<{
      avg: string | null;
    }>(
      `SELECT ROUND(AVG(duration_ms)::numeric, 2)::text AS avg
       FROM job_logs WHERE event = 'completed' AND duration_ms IS NOT NULL`,
    );

    return {
      retry_events: parseInt(retries.rows[0].count, 10),
      completed_worker_runs: parseInt(completed.rows[0].count, 10),
      average_processing_time_ms: parseFloat(avgDuration.rows[0].avg ?? '0'),
    };
  }

  async resetInventory(productId: number, stock: number) {
    await this.db.query('UPDATE inventory SET stock = $1 WHERE id = $2', [
      stock,
      productId,
    ]);
    return { product_id: productId, stock };
  }
}
