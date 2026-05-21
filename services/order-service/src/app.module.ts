import { MiddlewareConsumer, Module, NestModule } from '@nestjs/common';
import { CorrelationMiddleware } from '../../../shared/src/correlation.middleware';
import { OrdersController } from './orders.controller';
import { MetricsController } from './metrics.controller';
import { RabbitModule } from './rabbit.module';

@Module({
  imports: [RabbitModule],
  controllers: [OrdersController, MetricsController],
})
export class AppModule implements NestModule {
  configure(consumer: MiddlewareConsumer) {
    consumer.apply(CorrelationMiddleware).forRoutes('*');
  }
}
