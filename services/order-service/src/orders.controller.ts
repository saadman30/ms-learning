import {
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Param,
  ParseIntPipe,
  Post,
  Req,
} from '@nestjs/common';
import { Request } from 'express';
import {
  getCorrelationId,
  getTraceId,
} from '../../../shared/src/tracing.middleware';
import { maybeInjectRequestFailure, maybeInjectDbLatency } from '../../../shared/src/chaos-engine';
import { CreateOrderDto } from './dto/create-order.dto';
import { OrdersService } from './orders.service';

@Controller('orders')
export class OrdersController {
  constructor(private readonly orders: OrdersService) {}

  @Post()
  @HttpCode(HttpStatus.CREATED)
  async create(
    @Body() dto: CreateOrderDto,
    @Req() req: Request,
    @Headers('idempotency-key') idempotencyKey?: string,
  ) {
    await maybeInjectRequestFailure();
    await maybeInjectDbLatency();
    const correlationId = getCorrelationId(req);
    const traceId = getTraceId(req);
    return this.orders.createOrder(dto, correlationId, idempotencyKey, traceId);
  }

  @Get(':id')
  async getOne(@Param('id', ParseIntPipe) id: number) {
    return this.orders.getOrder(id);
  }
}
