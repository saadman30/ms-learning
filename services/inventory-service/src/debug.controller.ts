import { Body, Controller, Post } from '@nestjs/common';
import { InventoryService } from './inventory.service';

@Controller('debug')
export class DebugController {
  constructor(private readonly inventory: InventoryService) {}

  @Post('reset-inventory')
  async resetInventory(
    @Body() body: { product_id: number; stock: number },
  ) {
    return this.inventory.resetInventory(body.product_id, body.stock);
  }
}
