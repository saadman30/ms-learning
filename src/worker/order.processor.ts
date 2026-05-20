import { Logger } from '@nestjs/common';
import { Job, Worker } from 'bullmq';
import { Pool, PoolClient } from 'pg';
import { getRedisConnection } from '../queue/redis.connection';
import { ORDER_JOB_NAME, ORDERS_QUEUE_NAME } from '../queue/queue.constants';
import type { ProcessOrderJobData } from '../queue/order-job.types';

const logger = new Logger('OrderWorker');

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function shouldSimulateRandomFailure(): boolean {
  return process.env.SIMULATE_RANDOM_FAILURE === 'true';
}

function getArtificialWorkerDelayMs(): number {
  return parseInt(process.env.ARTIFICIAL_WORKER_DELAY_MS || '0', 10);
}

async function logJobEvent(
  client: PoolClient | Pool,
  params: {
    orderId: number;
    bullJobId: string | undefined;
    attempt: number;
    event: string;
    message?: string;
    durationMs?: number;
  },
) {
  await client.query(
    `INSERT INTO job_logs (order_id, bull_job_id, attempt, event, message, duration_ms)
     VALUES ($1, $2, $3, $4, $5, $6)`,
    [
      params.orderId,
      params.bullJobId ?? null,
      params.attempt,
      params.event,
      params.message ?? null,
      params.durationMs ?? null,
    ],
  );
}

export async function processOrderJob(
  job: Job<ProcessOrderJobData>,
  pool: Pool,
): Promise<void> {
  const { orderId, productId, quantity } = job.data;
  const attempt = job.attemptsMade + 1;
  const start = Date.now();
  const bullJobId = job.id ? String(job.id) : undefined;

  logger.log(
    JSON.stringify({
      event: 'job_started',
      orderId,
      jobId: bullJobId,
      attempt,
      productId,
      quantity,
    }),
  );

  const delayMs = getArtificialWorkerDelayMs();
  if (delayMs > 0) {
    logger.log(
      JSON.stringify({
        event: 'artificial_delay',
        orderId,
        delayMs,
      }),
    );
    await sleep(delayMs);
  }

  if (shouldSimulateRandomFailure() && Math.random() < 0.3) {
    logger.warn(
      JSON.stringify({
        event: 'simulated_failure',
        orderId,
        attempt,
      }),
    );
    await logJobEvent(pool, {
      orderId,
      bullJobId,
      attempt,
      event: 'simulated_failure',
      message: 'Random failure (30% chance)',
    });
    throw new Error('Random failure (experiment: worker retries)');
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');
    logger.log(
      JSON.stringify({ event: 'transaction_started', orderId, attempt }),
    );

    const orderLock = await client.query<{ status: string }>(
      `SELECT status FROM orders WHERE id = $1 FOR UPDATE`,
      [orderId],
    );

    if (orderLock.rowCount === 0) {
      await client.query('ROLLBACK');
      throw new Error(`Order ${orderId} not found`);
    }

    const status = orderLock.rows[0].status;

    if (status === 'COMPLETED') {
      await client.query('COMMIT');
      logger.log(
        JSON.stringify({
          event: 'idempotent_skip',
          orderId,
          message: 'Order already COMPLETED — no double inventory decrement',
        }),
      );
      await logJobEvent(client, {
        orderId,
        bullJobId,
        attempt,
        event: 'idempotent_skip',
        message: 'Already completed',
        durationMs: Date.now() - start,
      });
      return;
    }

    await client.query(
      `UPDATE orders SET status = 'PROCESSING', updated_at = NOW() WHERE id = $1`,
      [orderId],
    );

    logger.log(JSON.stringify({ event: 'lock_acquired', orderId, productId }));

    const invResult = await client.query<{ id: number; stock: number }>(
      `SELECT id, stock FROM inventory WHERE id = $1 FOR UPDATE`,
      [productId],
    );

    if (invResult.rowCount === 0) {
      await client.query(
        `UPDATE orders SET status = 'FAILED', updated_at = NOW() WHERE id = $1`,
        [orderId],
      );
      await client.query('COMMIT');
      throw new Error(`Product ${productId} not found`);
    }

    const stock = invResult.rows[0].stock;

    if (stock < quantity) {
      await client.query(
        `UPDATE orders SET status = 'FAILED', updated_at = NOW() WHERE id = $1`,
        [orderId],
      );
      await client.query('COMMIT');
      logger.log(
        JSON.stringify({
          event: 'rollback',
          orderId,
          reason: 'insufficient_stock',
          stock,
          quantity,
        }),
      );
      await logJobEvent(client, {
        orderId,
        bullJobId,
        attempt,
        event: 'failed',
        message: `Insufficient stock: have ${stock}, need ${quantity}`,
        durationMs: Date.now() - start,
      });
      return;
    }

    await client.query(
      `UPDATE inventory SET stock = stock - $1 WHERE id = $2`,
      [quantity, productId],
    );

    await client.query(
      `UPDATE orders SET status = 'COMPLETED', updated_at = NOW() WHERE id = $1`,
      [orderId],
    );

    await client.query('COMMIT');

    const durationMs = Date.now() - start;
    logger.log(
      JSON.stringify({
        event: 'commit_completed',
        orderId,
        durationMs,
        attempt,
      }),
    );

    await logJobEvent(client, {
      orderId,
      bullJobId,
      attempt,
      event: 'completed',
      message: 'Inventory decremented, order completed',
      durationMs,
    });
  } catch (err) {
    try {
      await client.query('ROLLBACK');
      logger.log(
        JSON.stringify({
          event: 'rollback',
          orderId,
          attempt,
          error: (err as Error).message,
          durationMs: Date.now() - start,
        }),
      );
    } catch {
      /* connection may be broken */
    }

    try {
      await client.query(
        `UPDATE orders SET status = 'FAILED', updated_at = NOW() WHERE id = $1`,
        [orderId],
      );
    } catch {
      /* db may be down */
    }

    await logJobEvent(pool, {
      orderId,
      bullJobId,
      attempt,
      event: 'retry_triggered',
      message: (err as Error).message,
      durationMs: Date.now() - start,
    });

    throw err;
  } finally {
    client.release();
  }
}

export function createOrderWorker(pool: Pool) {
  const concurrency = parseInt(process.env.WORKER_CONCURRENCY || '2', 10);

  const worker = new Worker<ProcessOrderJobData>(
    ORDERS_QUEUE_NAME,
    async (job) => {
      if (job.name !== ORDER_JOB_NAME) {
        throw new Error(`Unknown job name: ${job.name}`);
      }
      await processOrderJob(job, pool);
    },
    {
      connection: getRedisConnection(),
      concurrency,
    },
  );

  worker.on('failed', (job, err) => {
    logger.error(
      JSON.stringify({
        event: 'job_failed',
        jobId: job?.id,
        orderId: job?.data?.orderId,
        attemptsMade: job?.attemptsMade,
        error: err.message,
      }),
    );
  });

  worker.on('completed', (job) => {
    logger.log(
      JSON.stringify({
        event: 'job_completed',
        jobId: job.id,
        orderId: job.data.orderId,
        attemptsMade: job.attemptsMade,
      }),
    );
  });

  logger.log(
    `Worker listening on "${ORDERS_QUEUE_NAME}" (concurrency=${concurrency})`,
  );

  return worker;
}
