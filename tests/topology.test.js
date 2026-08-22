import test from 'node:test';
import assert from 'node:assert/strict';
import {
  backoffFor, delayTiers, deliveryAttempt, retryQueueName, retryRoutingKey, MAX_BACKOFF_MS,
  createEvent, assertEvent,
} from '@asynccheck/shared';

test('backoff doubles per attempt and is capped', () => {
  assert.equal(backoffFor(1, 1000), 1000);
  assert.equal(backoffFor(2, 1000), 2000);
  assert.equal(backoffFor(3, 1000), 4000);
  assert.equal(backoffFor(20, 1000), MAX_BACKOFF_MS);
});

test('one delay tier per distinct backoff, deduplicated at the cap', () => {
  assert.deepEqual(delayTiers(1000, 4), [1000, 2000, 4000]);
  assert.deepEqual(delayTiers(1000, 1), []);
  const capped = delayTiers(30000, 6);
  assert.deepEqual(capped, [30000, MAX_BACKOFF_MS], 'tiers collapse once the cap is hit');
});

test('retry queue naming keeps the delay out of the queue arguments', () => {
  assert.equal(retryQueueName('payment.commands', 2000), 'payment.commands.retry.2000ms');
  assert.equal(retryRoutingKey('payment.commands', 2000), 'payment.commands.2000');
});

test('delivery attempt is read from the explicit header', () => {
  assert.equal(deliveryAttempt({ properties: { headers: {} } }), 1);
  assert.equal(deliveryAttempt({ properties: { headers: { 'x-attempts': 2 } } }), 3);
  assert.equal(deliveryAttempt(undefined), 1);
});

test('event envelopes require an id, type and correlation id', () => {
  const event = createEvent({ type: 'order.created', correlationId: 'order-1', source: 'test' });
  assert.match(event.id, /^[0-9a-f-]{36}$/);
  assert.equal(assertEvent(event), event);
  assert.throws(() => createEvent({ correlationId: 'x' }), /type is required/);
  assert.throws(() => createEvent({ type: 'x' }), /correlationId is required/);
  assert.throws(() => assertEvent({ type: 'x' }), /id is required/);
});

test('two envelopes for the same order get distinct ids but share a correlation id', () => {
  const a = createEvent({ type: 'order.created', correlationId: 'order-1', source: 'test' });
  const b = createEvent({ type: 'inventory.reserve', correlationId: 'order-1', source: 'test' });
  assert.notEqual(a.id, b.id);
  assert.equal(a.correlationId, b.correlationId);
});
