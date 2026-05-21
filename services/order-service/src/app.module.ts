import { MiddlewareConsumer, Module, NestModule } from '@nestjs/common';
import { TracingMiddleware } from '../../../shared/src/tracing.middleware';
import { OrdersController } from './orders.controller';
import { MetricsController } from './metrics.controller';
import { ChaosController } from './chaos.controller';
import { RabbitModule } from './rabbit.module';

@Module({
  imports: [RabbitModule],
  controllers: [OrdersController, MetricsController, ChaosController],
})
export class AppModule implements NestModule {
  configure(consumer: MiddlewareConsumer) {
    consumer.apply(TracingMiddleware).forRoutes('*');
  }
}
