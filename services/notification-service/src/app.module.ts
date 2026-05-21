import { Module } from '@nestjs/common';
import { MetricsController } from './metrics.controller';
import { RabbitModule } from './rabbit.module';

@Module({
  imports: [RabbitModule],
  controllers: [MetricsController],
})
export class AppModule {}
