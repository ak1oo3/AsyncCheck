import test from 'node:test';
import assert from 'node:assert/strict';
import { parseOrderRequest } from '../services/order-service/src/routes.js';
import { totalCents } from '../services/order-service/src/repository.js';

const valid = {
  customerId: 'cust-1',
  items: [{ sku: 'sku-keyboard', quantity: 2, unitPriceCents: 12900 }],
};

test('accepts a valid order and normalises the sku', () => {
  const parsed = parseOrderRequest(valid);
  assert.equal(parsed.items[0].sku, 'SKU-KEYBOARD');
  assert.equal(parsed.simulate, null);
});

test('order total is computed from line items, never trusted from the client', () => {
  assert.equal(totalCents(parseOrderRequest(valid).items), 25800);
});

test('rejects malformed requests', () => {
  const cases = [
    [{}, /customerId is required/],
    [{ customerId: ' ' }, /customerId is required/],
    [{ ...valid, items: [] }, /non-empty array/],
    [{ ...valid, items: [{ sku: 'x', quantity: 1, unitPriceCents: 1 }] }, /sku is invalid/],
    [{ ...valid, items: [{ sku: 'SKU-A', quantity: 0, unitPriceCents: 1 }] }, /quantity must be/],
    [{ ...valid, items: [{ sku: 'SKU-A', quantity: 1.5, unitPriceCents: 1 }] }, /quantity must be/],
    [{ ...valid, items: [{ sku: 'SKU-A', quantity: 1, unitPriceCents: -1 }] }, /non-negative/],
    [{ ...valid, simulate: 'drop-database' }, /simulate must be one of/],
  ];
  for (const [body, pattern] of cases) {
    assert.throws(() => parseOrderRequest(body), pattern, JSON.stringify(body));
  }
});

test('rejects repeated skus so one order cannot double-reserve a line', () => {
  assert.throws(
    () => parseOrderRequest({
      ...valid,
      items: [
        { sku: 'SKU-A', quantity: 1, unitPriceCents: 1 },
        { sku: 'sku-a', quantity: 1, unitPriceCents: 1 },
      ],
    }),
    /repeated/,
  );
});
