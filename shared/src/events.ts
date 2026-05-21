export const EXCHANGE_EVENTS = 'learning.events';
export const EXCHANGE_DLX = 'learning.dlx';
export const EXCHANGE_RETRY = 'learning.retry';

export const ROUTING_KEYS = {
  ORDER_CREATED: 'order.created',
  INVENTORY_RESERVED: 'inventory.reserved',
  INVENTORY_REJECTED: 'inventory.rejected',
  ORDER_CONFIRMED: 'order.confirmed',
  ORDER_FAILED: 'order.failed',
} as const;

export type EventType =
  | 'OrderCreated'
  | 'InventoryReserved'
  | 'InventoryRejected'
  | 'OrderConfirmed'
  | 'OrderFailed';

export const EVENT_TYPE_TO_ROUTING: Record<EventType, string> = {
  OrderCreated: ROUTING_KEYS.ORDER_CREATED,
  InventoryReserved: ROUTING_KEYS.INVENTORY_RESERVED,
  InventoryRejected: ROUTING_KEYS.INVENTORY_REJECTED,
  OrderConfirmed: ROUTING_KEYS.ORDER_CONFIRMED,
  OrderFailed: ROUTING_KEYS.ORDER_FAILED,
};

export interface OrderCreatedPayload {
  orderId: number;
  productId: number;
  quantity: number;
}

export interface InventoryReservedPayload {
  orderId: number;
  productId: number;
  quantity: number;
  remainingStock: number;
}

export interface InventoryRejectedPayload {
  orderId: number;
  productId: number;
  quantity: number;
  reason: string;
}

export interface OrderConfirmedPayload {
  orderId: number;
  productId: number;
  quantity: number;
}

export interface OrderFailedPayload {
  orderId: number;
  productId: number;
  quantity: number;
  reason: string;
}

export type EventPayload =
  | OrderCreatedPayload
  | InventoryReservedPayload
  | InventoryRejectedPayload
  | OrderConfirmedPayload
  | OrderFailedPayload;

export const EVENT_SCHEMA_VERSION = 1;

export interface DomainEvent<T extends EventPayload = EventPayload> {
  eventId: string;
  eventType: EventType;
  correlationId: string;
  traceId?: string;
  version: number;
  timestamp: string;
  payload: T;
}

export function createEvent<T extends EventPayload>(
  eventType: EventType,
  correlationId: string,
  payload: T,
  eventId?: string,
  traceId?: string,
): DomainEvent<T> {
  return {
    eventId: eventId ?? crypto.randomUUID(),
    eventType,
    correlationId,
    traceId,
    version: EVENT_SCHEMA_VERSION,
    timestamp: new Date().toISOString(),
    payload,
  };
}

export function normalizeEvent(raw: DomainEvent): DomainEvent {
  return {
    ...raw,
    version: raw.version ?? 1,
  };
}

export function isStaleEvent(
  storedVersion: number | null,
  incomingVersion: number,
): boolean {
  if (storedVersion === null) return false;
  return incomingVersion < storedVersion;
}
