import { IsInt, IsPositive, Min } from 'class-validator';

export class CreateOrderDto {
  @IsInt()
  @Min(1)
  product_id!: number;

  @IsInt()
  @IsPositive()
  quantity!: number;
}
