import { Body, Controller, Get, Post } from '@nestjs/common';
import {
  getChaosConfig,
  resetChaosConfig,
  setChaosConfig,
  type ChaosConfig,
} from '../../../shared/src/chaos-engine';

@Controller('chaos')
export class ChaosController {
  @Get()
  get() {
    return getChaosConfig();
  }

  @Post()
  set(@Body() body: Partial<ChaosConfig>) {
    return setChaosConfig(body);
  }

  @Post('reset')
  reset() {
    return resetChaosConfig();
  }

  @Post('enable-retry-storm')
  enableRetryStorm() {
    return setChaosConfig({
      requestFailureRate: 0.35,
      dbLatencySpikeMs: 2000,
      rabbitPublishDelayMs: 500,
    });
  }

  @Post('disable')
  disable() {
    return resetChaosConfig();
  }
}
