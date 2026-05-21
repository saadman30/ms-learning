import { Controller, Get } from '@nestjs/common';
import { GatewayService } from './gateway.service';

@Controller('metrics')
export class MetricsController {
  constructor(private readonly gateway: GatewayService) {}

  @Get()
  get() {
    return this.gateway.getMetricsSnapshot();
  }
}
