export type OrderStatus =
  | 'PENDING'
  | 'PROCESSING'
  | 'COMPLETED'
  | 'FAILED';

export interface ProcessOrderJobData {
  orderId: number;
  productId: number;
  quantity: number;
}
