import { Controller, Get, Post } from '@nestjs/common';
import { OrdersService } from '../orders/orders.service';
import { MetricsService } from './metrics.service';

@Controller('metrics')
export class MetricsController {
  constructor(
    private readonly metrics: MetricsService,
    private readonly orders: OrdersService,
  ) {}

  @Get()
  async getMetrics() {
    const runtime = this.metrics.getSnapshot();
    const dbStats = await this.orders.getOrderStats();
    const inventory = await this.orders.getInventoryState();

    return {
      ...runtime,
      database: dbStats,
      inventory,
    };
  }

  /** Reset in-memory counters between load test runs */
  @Post('reset')
  resetCounters() {
    this.metrics.reset();
    return { message: 'Runtime metrics counters reset' };
  }
}
