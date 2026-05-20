import { Controller, Get, Post } from '@nestjs/common';
import { OrdersQueueService } from '../queue/orders-queue.service';
import { OrdersService } from '../orders/orders.service';
import { MetricsService } from './metrics.service';

@Controller('metrics')
export class MetricsController {
  constructor(
    private readonly metrics: MetricsService,
    private readonly orders: OrdersService,
    private readonly ordersQueue: OrdersQueueService,
  ) {}

  @Get()
  async getMetrics() {
    const runtime = this.metrics.getSnapshot();
    const dbStats = await this.orders.getOrderStats();
    const jobStats = await this.orders.getJobLogStats();
    const inventory = await this.orders.getInventoryState();

    const queue = this.ordersQueue.getQueue();
    const counts = await queue.getJobCounts(
      'waiting',
      'active',
      'completed',
      'failed',
      'delayed',
    );

    return {
      request_latency: runtime,
      queue: {
        name: queue.name,
        waiting: counts.waiting ?? 0,
        active: counts.active ?? 0,
        completed: counts.completed ?? 0,
        failed: counts.failed ?? 0,
        delayed: counts.delayed ?? 0,
        depth: (counts.waiting ?? 0) + (counts.active ?? 0) + (counts.delayed ?? 0),
      },
      worker: jobStats,
      database: dbStats,
      inventory,
      notes: {
        request_latency: 'Time until HTTP response (async returns at PENDING)',
        processing_latency: 'See worker.average_processing_time_ms',
        eventual_consistency:
          'pending_orders + queue.depth show backlog until workers catch up',
      },
    };
  }

  @Post('reset')
  resetCounters() {
    this.metrics.reset();
    return { message: 'Runtime metrics counters reset' };
  }
}
