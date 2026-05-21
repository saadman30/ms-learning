import { MiddlewareConsumer, Module, NestModule } from '@nestjs/common';
import { TracingMiddleware } from '../../../shared/src/tracing.middleware';
import { GatewayController } from './gateway.controller';
import { ChaosController } from './chaos.controller';
import { MetricsController } from './metrics.controller';
import { GatewayService } from './gateway.service';

@Module({
  controllers: [GatewayController, ChaosController, MetricsController],
  providers: [GatewayService],
})
export class AppModule implements NestModule {
  configure(consumer: MiddlewareConsumer) {
    consumer.apply(TracingMiddleware).forRoutes('*');
  }
}
