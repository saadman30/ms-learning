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
import { tracingHeaders } from '../../../shared/src/tracing.middleware';
import { CreateOrderDto } from './dto/create-order.dto';
import { GatewayService } from './gateway.service';

@Controller()
export class GatewayController {
  constructor(private readonly gateway: GatewayService) {}

  @Post('orders')
  @HttpCode(HttpStatus.CREATED)
  async create(
    @Body() dto: CreateOrderDto,
    @Req() req: Request,
    @Headers('idempotency-key') idempotencyKey?: string,
  ) {
    const headers = tracingHeaders(req);
    if (idempotencyKey) {
      headers['idempotency-key'] = idempotencyKey;
    }
    return this.gateway.proxyCreateOrder(dto, headers);
  }

  @Get('orders/:id')
  async getOne(@Param('id', ParseIntPipe) id: number, @Req() req: Request) {
    return this.gateway.proxyGetOrder(id, tracingHeaders(req));
  }

  @Get('health')
  health() {
    return { status: 'ok', service: 'api-gateway' };
  }
}
