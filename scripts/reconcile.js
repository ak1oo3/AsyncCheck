#!/usr/bin/env node
/**
 * Cross-service consistency audit.
 *
 * The whole point of a saga is that there is no distributed transaction, so the
 * only meaningful proof of correctness is to walk every order and check the
 * other services' records against it:
 *
 *   CONFIRMED => payment CAPTURED, shipment SCHEDULED, stock still reserved
 *   FAILED    => no captured payment left, no live shipment, stock released
 *
 * Anything else is money or stock stranded by a half-finished saga.
 */
import { GATEWAY, INVENTORY, PAYMENTS, SHIPPING, json, waitForHealth, makeChecker } from './lib.js';

const LIMIT = Number(process.argv[2] ?? 200);
await waitForHealth([GATEWAY, INVENTORY, PAYMENTS, SHIPPING]);

const { body: confirmed } = await json(`${GATEWAY}/orders?limit=${LIMIT}&status=CONFIRMED`);
const { body: failed } = await json(`${GATEWAY}/orders?limit=${LIMIT}&status=FAILED`);
const { body: inflight } = await json(`${GATEWAY}/orders?limit=${LIMIT}`);

const problems = [];
const note = (order, msg) => problems.push(`${order.status} ${order.id.slice(0, 8)}: ${msg}`);

for (const order of confirmed.orders) {
  const [payment, shipment, reservations] = await Promise.all([
    json(`${PAYMENTS}/payments/${order.id}`),
    json(`${SHIPPING}/shipments/${order.id}`),
    json(`${INVENTORY}/inventory/reservations/${order.id}`),
  ]);
  if (payment.body?.status !== 'CAPTURED') note(order, `payment is ${payment.body?.status ?? 'missing'}, expected CAPTURED`);
  if (shipment.body?.status !== 'SCHEDULED') note(order, `shipment is ${shipment.body?.status ?? 'missing'}, expected SCHEDULED`);
  if (!shipment.body?.tracking_no) note(order, 'confirmed without a tracking number');
  const held = reservations.body?.reservations ?? [];
  if (!held.length || held.some((r) => r.status !== 'RESERVED')) note(order, 'stock not held for a confirmed order');
}

for (const order of failed.orders) {
  const [payment, shipment, reservations] = await Promise.all([
    json(`${PAYMENTS}/payments/${order.id}`),
    json(`${SHIPPING}/shipments/${order.id}`),
    json(`${INVENTORY}/inventory/reservations/${order.id}`),
  ]);
  const paymentStatus = payment.status === 404 ? 'NONE' : payment.body?.status;
  if (!['NONE', 'DECLINED', 'REFUNDED'].includes(paymentStatus)) {
    note(order, `money stranded: payment is ${paymentStatus}`);
  }
  const shipmentStatus = shipment.status === 404 ? 'NONE' : shipment.body?.status;
  if (!['NONE', 'FAILED', 'CANCELLED'].includes(shipmentStatus)) {
    note(order, `shipment stranded: ${shipmentStatus}`);
  }
  const held = (reservations.body?.reservations ?? []).filter((r) => r.status === 'RESERVED');
  if (held.length) note(order, `stock stranded: ${held.map((r) => `${r.sku} x${r.quantity}`).join(', ')}`);
}

const stuck = inflight.orders.filter((o) => !['CONFIRMED', 'FAILED'].includes(o.status));
const t = makeChecker();
console.log(`audited ${confirmed.orders.length} confirmed and ${failed.orders.length} failed orders`);
t.check('no confirmed order is missing payment or shipment',
  !problems.some((p) => p.startsWith('CONFIRMED')),
  problems.filter((p) => p.startsWith('CONFIRMED')).slice(0, 3).join(' | '));
t.check('no failed order stranded money or stock',
  !problems.some((p) => p.startsWith('FAILED')),
  problems.filter((p) => p.startsWith('FAILED')).slice(0, 3).join(' | '));
t.check('no order stuck mid-saga', stuck.length === 0,
  stuck.slice(0, 3).map((o) => `${o.id.slice(0, 8)}=${o.status}`).join(', '));

const { body: stock } = await json(`${INVENTORY}/inventory`);
console.log('\nstock:', stock.products.map((p) => `${p.sku}=${p.on_hand}/${p.reserved}r`).join('  '));
if (problems.length) console.log(`\n${problems.length} problem(s):\n  ${problems.slice(0, 20).join('\n  ')}`);

process.exit(t.summary() ? 0 : 1);
