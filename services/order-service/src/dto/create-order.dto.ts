import { IsInt, IsPositive, Min } from 'class-validator';

export class CreateOrderDto {
  @IsInt()
  @Min(1)
  productId!: number;

  @IsInt()
  @IsPositive()
  quantity!: number;
}
