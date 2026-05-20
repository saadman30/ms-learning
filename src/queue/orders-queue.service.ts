import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
  ServiceUnavailableException,
} from '@nestjs/common';
import { Queue } from 'bullmq';
import { ORDER_JOB_NAME, ORDERS_QUEUE_NAME } from './queue.constants';
import { getRedisConnection } from './redis.connection';
import type { ProcessOrderJobData } from './order-job.types';

@Injectable()
export class OrdersQueueService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(OrdersQueueService.name);
  private queue!: Queue<ProcessOrderJobData>;

  async onModuleInit() {
    const attempts = parseInt(process.env.BULLMQ_JOB_ATTEMPTS || '3', 10);
    const backoffDelay = parseInt(
      process.env.BULLMQ_BACKOFF_DELAY_MS || '1000',
      10,
    );

    this.queue = new Queue<ProcessOrderJobData>(ORDERS_QUEUE_NAME, {
      connection: getRedisConnection(),
      defaultJobOptions: {
        attempts,
        backoff: {
          type: 'exponential',
          delay: backoffDelay,
        },
        removeOnComplete: { count: 1000 },
        removeOnFail: { count: 500 },
      },
    });

    this.logger.log(
      `BullMQ queue "${ORDERS_QUEUE_NAME}" ready (attempts=${attempts}, backoff=${backoffDelay}ms)`,
    );
  }

  async onModuleDestroy() {
    await this.queue?.close();
  }

  async enqueueProcessOrder(data: ProcessOrderJobData): Promise<string> {
    try {
      const job = await this.queue.add(ORDER_JOB_NAME, data, {
        jobId: `order-${data.orderId}`,
      });
      this.logger.log(
        JSON.stringify({
          event: 'job_enqueued',
          orderId: data.orderId,
          jobId: job.id,
          productId: data.productId,
          quantity: data.quantity,
        }),
      );
      return String(job.id);
    } catch (err) {
      this.logger.error(
        JSON.stringify({
          event: 'enqueue_failed',
          orderId: data.orderId,
          error: (err as Error).message,
        }),
      );
      throw new ServiceUnavailableException(
        'Queue unavailable — order saved as PENDING but job was not enqueued',
      );
    }
  }

  getQueue(): Queue<ProcessOrderJobData> {
    return this.queue;
  }
}
