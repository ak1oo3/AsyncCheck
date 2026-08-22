import { randomUUID } from 'node:crypto';

/**
 * Every message on the bus is this envelope. `id` is the idempotency key:
 * consumers record it and refuse to apply the same envelope twice.
 *
 *   id            unique per emitted message (NOT per order)
 *   type          routing key, e.g. "payment.charge"
 *   correlationId the saga id == order id; one trace/one order shares it
 *   causationId   id of the message that caused this one (event lineage)
 */
export function createEvent({ type, correlationId, causationId = null, source, payload = {}, version = 1 }) {
  if (!type) throw new Error('event.type is required');
  if (!correlationId) throw new Error('event.correlationId is required');
  return {
    id: randomUUID(),
    type,
    version,
    correlationId,
    causationId,
    source,
    occurredAt: new Date().toISOString(),
    payload,
  };
}

const REQUIRED = ['id', 'type', 'correlationId', 'occurredAt'];

export function assertEvent(event) {
  if (!event || typeof event !== 'object') throw new Error('event must be an object');
  for (const key of REQUIRED) {
    if (!event[key]) throw new Error(`event.${key} is required`);
  }
  return event;
}

export const EVENTS = Object.freeze({
  ORDER_CREATED: 'order.created',
  ORDER_CONFIRMED: 'order.confirmed',
  ORDER_FAILED: 'order.failed',

  INVENTORY_RESERVE: 'inventory.reserve',
  INVENTORY_RESERVED: 'inventory.reserved',
  INVENTORY_REJECTED: 'inventory.rejected',
  INVENTORY_RELEASE: 'inventory.release',
  INVENTORY_RELEASED: 'inventory.released',

  PAYMENT_CHARGE: 'payment.charge',
  PAYMENT_COMPLETED: 'payment.completed',
  PAYMENT_FAILED: 'payment.failed',
  PAYMENT_REFUND: 'payment.refund',
  PAYMENT_REFUNDED: 'payment.refunded',

  SHIPPING_SCHEDULE: 'shipping.schedule',
  SHIPPING_SCHEDULED: 'shipping.scheduled',
  SHIPPING_FAILED: 'shipping.failed',
  SHIPPING_CANCEL: 'shipping.cancel',
  SHIPPING_CANCELLED: 'shipping.cancelled',
});
