import { Module } from '@nestjs/common';
import { DebugController } from './debug.controller';
import { MetricsController } from './metrics.controller';
import { RabbitModule } from './rabbit.module';

@Module({
  imports: [RabbitModule],
  controllers: [MetricsController, DebugController],
})
export class AppModule {}
