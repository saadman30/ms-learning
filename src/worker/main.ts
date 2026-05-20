import { Logger } from '@nestjs/common';
import { Pool } from 'pg';
import { createOrderWorker } from './order.processor';

const logger = new Logger('WorkerBootstrap');

async function bootstrap() {
  const pool = new Pool({
    host: process.env.DATABASE_HOST || 'localhost',
    port: parseInt(process.env.DATABASE_PORT || '5432', 10),
    user: process.env.DATABASE_USER || 'postgres',
    password: process.env.DATABASE_PASSWORD || 'postgres',
    database: process.env.DATABASE_NAME || 'core_monolith',
    max: 20,
  });

  await connectWithRetry(pool);
  logger.log('PostgreSQL pool ready (worker)');

  const worker = createOrderWorker(pool);

  const shutdown = async (signal: string) => {
    logger.log(`Received ${signal}, closing worker...`);
    await worker.close();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));

  logger.log('Order worker running — waiting for jobs');
}

async function connectWithRetry(pool: Pool, maxAttempts = 30, delayMs = 2000) {
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      await pool.query('SELECT 1');
      return;
    } catch (err) {
      logger.warn(
        `DB connect attempt ${attempt}/${maxAttempts}: ${(err as Error).message}`,
      );
      if (attempt === maxAttempts) throw err;
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
}

bootstrap().catch((err) => {
  logger.error(err);
  process.exit(1);
});
