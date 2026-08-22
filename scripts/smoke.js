#!/usr/bin/env node
/**
 * End-to-end acceptance run against a live stack (`npm run up` first).
 *
 * Covers the happy path and every failure path the saga knows how to unwind,
 * asserting on the *state of the other services' databases* -- not just on the
 * order status -- because "the order says FAILED but the money is gone" is
 * exactly the bug this architecture exists to prevent.
 */
import {
  GATEWAY, INVENTORY, PAYMENTS, SHIPPING, NOTIFICATIONS,
  json, waitForHealth, placeOrder, waitForTerminal, makeChecker, ORDER_ITEMS,
} from './lib.js';

const t = makeChecker();

const stockFor = async (sku) => {
  const { body } = await json(`${INVENTORY}/inventory`);
  return body.products.find((p) => p.sku === sku)?.on_hand ?? null;
};

async function happyPath() {
  console.log('\n1. happy path: order -> reserve -> charge -> ship -> confirm');
  const before = await stockFor('SKU-KEYBOARD');
  const created = await placeOrder({ customerId: 'cust-happy', items: ORDER_ITEMS });
  const order = await waitForTerminal(created.id);

  t.check('order is CONFIRMED', order.status === 'CONFIRMED', order.status);
  t.check('all three saga steps COMPLETED', order.saga.every((s) => s.status === 'COMPLETED'),
    order.saga.map((s) => `${s.step}=${s.status}`).join(' '));

  const payment = await json(`${PAYMENTS}/payments/${order.id}`);
  t.check('payment CAPTURED', payment.body?.status === 'CAPTURED', payment.body?.provider_ref);

  const shipment = await json(`${SHIPPING}/shipments/${order.id}`);
  t.check('shipment SCHEDULED with tracking', shipment.body?.status === 'SCHEDULED' && Boolean(shipment.body?.tracking_no),
    shipment.body?.tracking_no);

  const after = await stockFor('SKU-KEYBOARD');
  t.check('stock decremented exactly once', after === before - 1, `${before} -> ${after}`);

  const notes = await json(`${NOTIFICATIONS}/notifications?orderId=${order.id}`);
  const templates = (notes.body?.notifications ?? []).map((n) => n.template);
  t.check('customer notified of confirmation', templates.includes('order_confirmed'), templates.join(', '));
  return order;
}

async function paymentFailure() {
  console.log('\n2. payment declines: stock must be released, nothing shipped');
  const before = await stockFor('SKU-KEYBOARD');
  const created = await placeOrder({ customerId: 'cust-declined', items: ORDER_ITEMS, simulate: 'payment_failure' });
  const order = await waitForTerminal(created.id);

  t.check('order is FAILED', order.status === 'FAILED', order.failureReason);
  const step = (name) => order.saga.find((s) => s.step === name)?.status;
  t.check('CHARGE_PAYMENT marked FAILED', step('CHARGE_PAYMENT') === 'FAILED', step('CHARGE_PAYMENT'));
  t.check('RESERVE_INVENTORY compensated', step('RESERVE_INVENTORY') === 'COMPENSATED', step('RESERVE_INVENTORY'));

  const after = await stockFor('SKU-KEYBOARD');
  t.check('stock returned to its starting level', after === before, `${before} -> ${after}`);

  const reservations = await json(`${INVENTORY}/inventory/reservations/${order.id}`);
  t.check('reservation rows marked RELEASED',
    (reservations.body?.reservations ?? []).every((r) => r.status === 'RELEASED'));

  const shipment = await json(`${SHIPPING}/shipments/${order.id}`);
  t.check('no shipment was ever created', shipment.status === 404, `HTTP ${shipment.status}`);

  const payment = await json(`${PAYMENTS}/payments/${order.id}`);
  t.check('payment recorded as DECLINED', payment.body?.status === 'DECLINED', payment.body?.failure_code);
}

async function shippingFailure() {
  console.log('\n3. carrier fails after capture: refund THEN release, in that order');
  const before = await stockFor('SKU-KEYBOARD');
  const created = await placeOrder({ customerId: 'cust-noship', items: ORDER_ITEMS, simulate: 'shipping_failure' });
  const order = await waitForTerminal(created.id);

  t.check('order is FAILED', order.status === 'FAILED', order.failureReason);
  const step = (name) => order.saga.find((s) => s.step === name)?.status;
  t.check('CREATE_SHIPMENT FAILED', step('CREATE_SHIPMENT') === 'FAILED', step('CREATE_SHIPMENT'));
  t.check('CHARGE_PAYMENT compensated (refunded)', step('CHARGE_PAYMENT') === 'COMPENSATED', step('CHARGE_PAYMENT'));
  t.check('RESERVE_INVENTORY compensated (released)', step('RESERVE_INVENTORY') === 'COMPENSATED', step('RESERVE_INVENTORY'));

  const payment = await json(`${PAYMENTS}/payments/${order.id}`);
  t.check('payment REFUNDED, customer made whole', payment.body?.status === 'REFUNDED', payment.body?.status);

  const after = await stockFor('SKU-KEYBOARD');
  t.check('stock returned to its starting level', after === before, `${before} -> ${after}`);
}

async function insufficientStock() {
  console.log('\n4. not enough stock: saga fails at step 1 with no compensating traffic');
  const created = await placeOrder({
    customerId: 'cust-greedy',
    items: [{ sku: 'SKU-RARE', quantity: 999, unitPriceCents: 24900 }],
  });
  const order = await waitForTerminal(created.id);

  t.check('order is FAILED', order.status === 'FAILED', order.failureReason);
  t.check('failure reason is insufficient_stock', order.failureReason === 'insufficient_stock', order.failureReason);
  const payment = await json(`${PAYMENTS}/payments/${order.id}`);
  t.check('card was never charged', payment.status === 404, `HTTP ${payment.status}`);
}

async function apiIdempotency() {
  console.log('\n5. client retry with an Idempotency-Key starts one saga, not two');
  const key = `smoke-${Date.now()}`;
  const first = await placeOrder({ customerId: 'cust-retry', items: ORDER_ITEMS }, { 'Idempotency-Key': key });
  const second = await placeOrder({ customerId: 'cust-retry', items: ORDER_ITEMS }, { 'Idempotency-Key': key });

  t.check('same order id returned', first.id === second.id, first.id);
  t.check('second response flagged as a replay', second.replayed === true);
  const order = await waitForTerminal(first.id);
  t.check('single saga reached a terminal state', ['CONFIRMED', 'FAILED'].includes(order.status), order.status);
}

async function validation() {
  console.log('\n6. input validation at the edge');
  const cases = [
    ['missing customerId', { items: ORDER_ITEMS }],
    ['empty items', { customerId: 'x', items: [] }],
    ['bad quantity', { customerId: 'x', items: [{ sku: 'SKU-CABLE', quantity: 0, unitPriceCents: 1 }] }],
    ['unknown simulate directive', { customerId: 'x', items: ORDER_ITEMS, simulate: 'nope' }],
  ];
  for (const [name, body] of cases) {
    const res = await json(`${GATEWAY}/orders`, { method: 'POST', body: JSON.stringify(body) });
    t.check(`rejects ${name} with 400`, res.status === 400, `HTTP ${res.status}`);
  }
}

const services = [GATEWAY, INVENTORY, PAYMENTS, SHIPPING, NOTIFICATIONS];
console.log('waiting for services...');
await waitForHealth(services);
console.log('all five services ready');

await happyPath();
await paymentFailure();
await shippingFailure();
await insufficientStock();
await apiIdempotency();
await validation();

const { body: stats } = await json(`${GATEWAY}/stats`);
console.log('\ngateway stats:', JSON.stringify(stats));

process.exit(t.summary() ? 0 : 1);
