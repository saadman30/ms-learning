import {
  Body,
  Controller,
  Headers,
  HttpCode,
  HttpStatus,
  Post,
} from '@nestjs/common';
import { CreateOrderDto } from './dto/create-order.dto';
import { OrdersService } from './orders.service';

@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  /** Phase 2: async — PENDING order + queue job, immediate response */
  @Post()
  @HttpCode(HttpStatus.CREATED)
  createAsync(
    @Body() dto: CreateOrderDto,
    @Headers('idempotency-key') idempotencyKey?: string,
  ) {
    return this.ordersService.createOrderAsync(dto, idempotencyKey);
  }

  /** Phase 1 comparison: sync transaction in request */
  @Post('sync')
  @HttpCode(HttpStatus.CREATED)
  createSync(
    @Body() dto: CreateOrderDto,
    @Headers('idempotency-key') idempotencyKey?: string,
  ) {
    return this.ordersService.createOrderSync(dto, idempotencyKey);
  }

  @Post('unsafe')
  @HttpCode(HttpStatus.CREATED)
  createUnsafe(@Body() dto: CreateOrderDto) {
    return this.ordersService.createOrderUnsafe(dto);
  }
}
