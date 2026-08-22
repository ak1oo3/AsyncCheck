import test from 'node:test';
import assert from 'node:assert/strict';
import { decide, STATUS, STEPS } from '../services/order-service/src/saga.js';
import { EVENTS } from '@asynccheck/shared';

const order = {
  id: '11111111-1111-1111-1111-111111111111',
  customerId: 'cust-1',
  totalCents: 12900,
  currency: 'USD',
  simulate: null,
  failureReason: null,
  items: [{ sku: 'SKU-KEYBOARD', quantity: 1, unitPriceCents: 12900 }],
};

const snapshot = (status, steps) => ({
  status,
  order,
  steps: STEPS.map((s) => ({
    step: s.name,
    seq: s.seq,
    status: steps?.[s.name] ?? 'PENDING',
    detail: s.name === 'CHARGE_PAYMENT' ? { providerRef: 'ch_test' } : {},
  })),
});

const event = (type, payload = {}) => ({
  id: 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
  type,
  correlationId: order.id,
  occurredAt: new Date().toISOString(),
  payload,
});

test('forward path: reservation advances the saga to payment', () => {
  const d = decide(snapshot(STATUS.AWAITING_INVENTORY), event(EVENTS.INVENTORY_RESERVED));
  assert.equal(d.status, STATUS.AWAITING_PAYMENT);
  assert.deepEqual(d.emit.map((e) => e.type), [EVENTS.PAYMENT_CHARGE]);
  assert.equal(d.emit[0].payload.amountCents, 12900);
});

test('forward path: capture advances the saga to shipping', () => {
  const d = decide(
    snapshot(STATUS.AWAITING_PAYMENT, { RESERVE_INVENTORY: 'COMPLETED' }),
    event(EVENTS.PAYMENT_COMPLETED, { providerRef: 'ch_1' }),
  );
  assert.equal(d.status, STATUS.AWAITING_SHIPMENT);
  assert.deepEqual(d.emit.map((e) => e.type), [EVENTS.SHIPPING_SCHEDULE]);
  assert.equal(d.steps[0].detail.providerRef, 'ch_1');
});

test('forward path: a scheduled shipment confirms the order', () => {
  const d = decide(
    snapshot(STATUS.AWAITING_SHIPMENT, { RESERVE_INVENTORY: 'COMPLETED', CHARGE_PAYMENT: 'COMPLETED' }),
    event(EVENTS.SHIPPING_SCHEDULED, { trackingNo: '1Z9', carrier: 'UPS' }),
  );
  assert.equal(d.status, STATUS.CONFIRMED);
  assert.equal(d.terminal, 'confirmed');
  assert.deepEqual(d.emit.map((e) => e.type), [EVENTS.ORDER_CONFIRMED]);
});

test('rejected stock fails the order without emitting any compensation', () => {
  const d = decide(
    snapshot(STATUS.AWAITING_INVENTORY),
    event(EVENTS.INVENTORY_REJECTED, { reason: 'insufficient_stock' }),
  );
  assert.equal(d.status, STATUS.FAILED);
  assert.equal(d.failureReason, 'insufficient_stock');
  assert.deepEqual(d.emit.map((e) => e.type), [EVENTS.ORDER_FAILED]);
});

test('declined payment releases the reserved stock', () => {
  const d = decide(
    snapshot(STATUS.AWAITING_PAYMENT, { RESERVE_INVENTORY: 'COMPLETED' }),
    event(EVENTS.PAYMENT_FAILED, { reason: 'card_declined' }),
  );
  assert.equal(d.status, STATUS.COMPENSATING);
  assert.deepEqual(d.emit.map((e) => e.type), [EVENTS.INVENTORY_RELEASE]);
  assert.equal(d.compensating, 'RESERVE_INVENTORY');
});

test('shipping failure compensates in strict reverse order: refund, then release', () => {
  const completed = { RESERVE_INVENTORY: 'COMPLETED', CHARGE_PAYMENT: 'COMPLETED' };

  const first = decide(
    snapshot(STATUS.AWAITING_SHIPMENT, completed),
    event(EVENTS.SHIPPING_FAILED, { reason: 'no_carrier_capacity' }),
  );
  assert.equal(first.status, STATUS.COMPENSATING);
  assert.deepEqual(first.emit.map((e) => e.type), [EVENTS.PAYMENT_REFUND], 'refund must come first');
  assert.equal(first.emit[0].payload.providerRef, 'ch_test', 'refund carries the captured payment ref');

  const second = decide(
    snapshot(STATUS.COMPENSATING, { ...completed, CREATE_SHIPMENT: 'FAILED' }),
    event(EVENTS.PAYMENT_REFUNDED, {}),
  );
  assert.deepEqual(second.emit.map((e) => e.type), [EVENTS.INVENTORY_RELEASE], 'release comes second');

  const third = decide(
    snapshot(STATUS.COMPENSATING, {
      RESERVE_INVENTORY: 'COMPLETED', CHARGE_PAYMENT: 'COMPENSATED', CREATE_SHIPMENT: 'FAILED',
    }),
    event(EVENTS.INVENTORY_RELEASED, {}),
  );
  assert.equal(third.status, STATUS.FAILED);
  assert.equal(third.terminal, 'failed');
  assert.deepEqual(third.emit.map((e) => e.type), [EVENTS.ORDER_FAILED]);
});

test('a redelivered reply for a settled step is a no-op', () => {
  const d = decide(
    snapshot(STATUS.AWAITING_PAYMENT, { RESERVE_INVENTORY: 'COMPLETED' }),
    event(EVENTS.INVENTORY_RESERVED),
  );
  assert.equal(d, null);
});

test('no reply can move a saga that already reached a terminal state', () => {
  for (const status of [STATUS.CONFIRMED, STATUS.FAILED]) {
    for (const type of [EVENTS.PAYMENT_COMPLETED, EVENTS.SHIPPING_SCHEDULED, EVENTS.INVENTORY_RELEASED]) {
      assert.equal(decide(snapshot(status, { RESERVE_INVENTORY: 'COMPLETED' }), event(type)), null,
        `${type} must not move a ${status} order`);
    }
  }
});

test('unknown event types are ignored', () => {
  assert.equal(decide(snapshot(STATUS.AWAITING_PAYMENT), event('something.else')), null);
});
