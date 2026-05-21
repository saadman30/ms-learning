import { Module } from '@nestjs/common';
import { DebugController } from './debug.controller';
import { MetricsController } from './metrics.controller';
import { ChaosController } from './chaos.controller';
import { RabbitModule } from './rabbit.module';

@Module({
  imports: [RabbitModule],
  controllers: [MetricsController, DebugController, ChaosController],
})
export class AppModule {}
