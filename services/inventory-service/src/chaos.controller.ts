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

  @Post('inventory-down')
  inventoryDown() {
    return setChaosConfig({ inventoryDown: true });
  }

  @Post('reset')
  reset() {
    return resetChaosConfig();
  }
}
