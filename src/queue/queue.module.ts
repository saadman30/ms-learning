import { Global, Module } from '@nestjs/common';
import { OrdersQueueService } from './orders-queue.service';

@Global()
@Module({
  providers: [OrdersQueueService],
  exports: [OrdersQueueService],
})
export class QueueModule {}
