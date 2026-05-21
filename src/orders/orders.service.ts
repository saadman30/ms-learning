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
import { CreateOrderDto } from './dto/create-order.dto';

export interface OrderResult {
  order_id: number;
  product_id: number;
  quantity: number;
  remaining_stock: number;
  idempotent_replay?: boolean;
}

@Injectable()
export class OrdersService {
  private readonly logger = new Logger(OrdersService.name);
  private readonly artificialDelay =
    process.env.ARTIFICIAL_TX_DELAY === 'true';

  constructor(
    private readonly db: DatabaseService,
    private readonly metrics: MetricsService,
  ) {}

  /**
   * BROKEN: No transaction, no row lock.
   * Classic read-check-write race under concurrency.
   */
  async createOrderUnsafe(dto: CreateOrderDto): Promise<OrderResult> {
    const start = Date.now();
    let success = false;

    try {
      const stockResult = await this.db.query<{ stock: number }>(
        'SELECT stock FROM inventory WHERE id = $1',
        [dto.product_id],
      );

      if (stockResult.rowCount === 0) {
        throw new NotFoundException(`Product ${dto.product_id} not found`);
      }

      const stock = stockResult.rows[0].stock;

      // Spec: stock > quantity (intentionally strict; race is the main bug)
      if (stock <= dto.quantity) {
        throw new BadRequestException(
          `Insufficient stock: have ${stock}, need ${dto.quantity}`,
        );
      }

      const orderResult = await this.db.query<{ id: number }>(
        `INSERT INTO orders (product_id, quantity) VALUES ($1, $2) RETURNING id`,
        [dto.product_id, dto.quantity],
      );

      const updateResult = await this.db.query<{ stock: number }>(
        `UPDATE inventory SET stock = stock - $1 WHERE id = $2 RETURNING stock`,
        [dto.quantity, dto.product_id],
      );

      success = true;
      return {
        order_id: orderResult.rows[0].id,
        product_id: dto.product_id,
        quantity: dto.quantity,
        remaining_stock: updateResult.rows[0].stock,
      };
    } catch (err) {
      if (
        err instanceof BadRequestException ||
        err instanceof NotFoundException
      ) {
        throw err;
      }
      // CHECK constraint violation: stock would go below 0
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

  /**
   * SAFE: Transaction + SELECT FOR UPDATE + optional pg_sleep for contention study.
   */
  async createOrderSafe(
    dto: CreateOrderDto,
    idempotencyKey?: string,
  ): Promise<OrderResult> {
    const start = Date.now();
    let success = false;
    const client = await this.db.getClient();

    try {
      if (idempotencyKey) {
        const existing = await this.findIdempotentOrder(
          idempotencyKey,
          client,
        );
        if (existing) {
          success = true;
          return { ...existing, idempotent_replay: true };
        }
      }

      await client.query('BEGIN');
      this.logger.log(`[tx] transaction start product_id=${dto.product_id}`);

      const lockStart = Date.now();
      const invResult = await this.db.query<{ id: number; stock: number }>(
        `SELECT id, stock FROM inventory WHERE id = $1 FOR UPDATE`,
        [dto.product_id],
        client,
      );

      if (invResult.rowCount === 0) {
        await client.query('ROLLBACK');
        throw new NotFoundException(`Product ${dto.product_id} not found`);
      }

      this.logger.log(
        `[tx] lock acquired (${Date.now() - lockStart}ms) product_id=${dto.product_id}`,
      );

      const stock = invResult.rows[0].stock;

      if (stock < dto.quantity) {
        await client.query('ROLLBACK');
        this.logger.log(`[tx] rollback insufficient stock`);
        throw new BadRequestException(
          `Insufficient stock: have ${stock}, need ${dto.quantity}`,
        );
      }

      if (this.artificialDelay) {
        this.logger.log('[tx] artificial delay pg_sleep(1)');
        await this.db.query('SELECT pg_sleep(1)', [], client);
      }

      const orderResult = await this.db.query<{ id: number }>(
        `INSERT INTO orders (product_id, quantity) VALUES ($1, $2) RETURNING id`,
        [dto.product_id, dto.quantity],
        client,
      );

      const updateResult = await this.db.query<{ stock: number }>(
        `UPDATE inventory SET stock = stock - $1 WHERE id = $2 RETURNING stock`,
        [dto.quantity, dto.product_id],
        client,
      );

      const orderId = orderResult.rows[0].id;

      if (idempotencyKey) {
        await this.db.query(
          `INSERT INTO idempotency_keys (key, order_id, product_id, quantity)
           VALUES ($1, $2, $3, $4)`,
          [idempotencyKey, orderId, dto.product_id, dto.quantity],
          client,
        );
      }

      await client.query('COMMIT');
      const duration = Date.now() - start;
      this.logger.log(`[tx] commit (${duration}ms total)`);

      success = true;
      return {
        order_id: orderId,
        product_id: dto.product_id,
        quantity: dto.quantity,
        remaining_stock: updateResult.rows[0].stock,
      };
    } catch (err) {
      try {
        await client.query('ROLLBACK');
        this.logger.log(`[tx] rollback (${Date.now() - start}ms)`);
      } catch {
        /* connection may already be broken */
      }

      if (
        err instanceof BadRequestException ||
        err instanceof NotFoundException
      ) {
        throw err;
      }
      if ((err as { code?: string }).code === '23505' && idempotencyKey) {
        const replay = await this.findIdempotentOrder(idempotencyKey);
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
        endpoint: 'safe',
      });
    }
  }

  private async findIdempotentOrder(
    key: string,
    client?: PoolClient,
  ): Promise<OrderResult | null> {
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

    return {
      order_id: row.order_id,
      product_id: row.product_id,
      quantity: row.quantity,
      remaining_stock: stockResult.rows[0]?.stock ?? 0,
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
    return {
      order_count: parseInt(orders.rows[0].count, 10),
      total_quantity_ordered: parseInt(sumQty.rows[0].total ?? '0', 10),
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
