#!/usr/bin/env node
/**
 * The failure-mode drills. Everything here attacks the guarantee that matters:
 * RabbitMQ promises at-least-once delivery, so every consumer must survive
 * seeing the same message again -- and a message that can never succeed must not
 * block the queue behind it.
 *
 * Run against a live stack. For the poison-message drill, start the stack with
 * short retries so the run finishes quickly:
 *   AMQP_MAX_ATTEMPTS=3 AMQP_RETRY_DELAY_MS=1000 npm run up
 */
import amqp from 'amqplib';
import pg from 'pg';
import { randomUUID } from 'node:crypto';
import {
  GATEWAY, INVENTORY, json, placeOrder, waitForTerminal, waitForHealth,
  sleep, makeChecker, scrapeMetric, ORDER_ITEMS,
} from './lib.js';

const AMQP_URL = process.env.AMQP_URL ?? 'amqp://asynccheck:asynccheck@localhost:5672';
const ORDER_DB = process.env.ORDER_DATABASE_URL ?? 'postgres://order_svc:order_svc@localhost:5432/order_db';
const EXCHANGE = 'orders.events';
const MAX_ATTEMPTS = Number(process.env.AMQP_MAX_ATTEMPTS ?? 5);
const RETRY_DELAY_MS = Number(process.env.AMQP_RETRY_DELAY_MS ?? 5000);

const t = makeChecker();
await waitForHealth([GATEWAY, INVENTORY]);

const conn = await amqp.connect(AMQP_URL);
const ch = await conn.createConfirmChannel();
const db = new pg.Pool({ connectionString: ORDER_DB });

const publish = (routingKey, envelope, headers = {}) =>
  new Promise((resolve, reject) =>
    ch.publish(EXCHANGE, routingKey, Buffer.from(JSON.stringify(envelope)), {
      persistent: true, contentType: 'application/json', messageId: envelope.id, headers,
    }, (err) => (err ? reject(err) : resolve())),
  );

const stockFor = async (sku) => {
  const { body } = await json(`${INVENTORY}/inventory`);
  return body.products.find((p) => p.sku === sku)?.on_hand ?? null;
};

// ---------------------------------------------------------------------------
console.log('\n1. duplicate COMMAND delivery: replay the exact inventory.reserve');
// Read the envelope the order service actually published, then put a byte-identical
// copy (same event id) back on the exchange -- precisely what a broker redelivery
// looks like to the consumer.
const created = await placeOrder({ customerId: 'chaos-dup', items: ORDER_ITEMS });
const order = await waitForTerminal(created.id);
t.check('baseline order confirmed', order.status === 'CONFIRMED', order.status);

const stockBefore = await stockFor('SKU-KEYBOARD');
const dupsBefore = await scrapeMetric(INVENTORY, 'events_duplicate_dropped_total');

const { rows } = await db.query(
  `SELECT payload FROM outbox WHERE correlation_id = $1 AND event_type = 'inventory.reserve'`,
  [order.id],
);
t.check('found the original reserve command', rows.length === 1);
await publish('inventory.reserve', rows[0].payload);
await sleep(1500);

const stockAfter = await stockFor('SKU-KEYBOARD');
const dupsAfter = await scrapeMetric(INVENTORY, 'events_duplicate_dropped_total');
t.check('stock NOT decremented a second time', stockAfter === stockBefore, `${stockBefore} -> ${stockAfter}`);
t.check('duplicate was counted and dropped', dupsAfter > dupsBefore, `${dupsBefore} -> ${dupsAfter}`);

// ---------------------------------------------------------------------------
console.log('\n2. duplicate REPLY delivery: replay payment.completed at the orchestrator');
const sagaDupsBefore = await scrapeMetric(GATEWAY, 'events_duplicate_dropped_total');
// The orchestrator's own ledger row proves it saw payment.completed; rebuild that
// envelope from the ledger and replay it.
const { rows: ledger } = await db.query(
  `SELECT event_id FROM processed_events WHERE correlation_id = $1 AND event_type = 'payment.completed'`,
  [order.id],
);
t.check('orchestrator recorded the original reply', ledger.length === 1);
await publish('payment.completed', {
  id: ledger[0].event_id,
  type: 'payment.completed',
  version: 1,
  correlationId: order.id,
  source: 'chaos-script',
  occurredAt: new Date().toISOString(),
  payload: { orderId: order.id, providerRef: 'ch_replayed', amountCents: 1, currency: 'USD' },
});
await sleep(1500);

const afterReplay = await json(`${GATEWAY}/orders/${order.id}`);
const sagaDupsAfter = await scrapeMetric(GATEWAY, 'events_duplicate_dropped_total');
t.check('order still CONFIRMED, saga did not re-run', afterReplay.body.status === 'CONFIRMED', afterReplay.body.status);
t.check('orchestrator dropped the replayed reply', sagaDupsAfter > sagaDupsBefore, `${sagaDupsBefore} -> ${sagaDupsAfter}`);
t.check('no second shipment command was emitted',
  (await db.query(`SELECT count(*)::int AS n FROM outbox WHERE correlation_id = $1 AND event_type = 'shipping.schedule'`, [order.id])).rows[0].n === 1);

// ---------------------------------------------------------------------------
console.log('\n3. poison message: retried, parked, and the queue keeps draining');
const parkedBefore = (await ch.checkQueue('inventory.commands.parking')).messageCount;
// `items: null` makes the handler throw rather than reject -- an unrecoverable
// bug, not a business outcome, so it must exhaust retries and be parked.
await publish('inventory.reserve', {
  id: randomUUID(),
  type: 'inventory.reserve',
  version: 1,
  correlationId: randomUUID(),
  source: 'chaos-script',
  occurredAt: new Date().toISOString(),
  payload: { orderId: randomUUID(), items: null },
});

const waitMs = MAX_ATTEMPTS * (RETRY_DELAY_MS + 700);
console.log(`   waiting ${(waitMs / 1000).toFixed(1)}s for ${MAX_ATTEMPTS} attempts...`);
await sleep(waitMs);

const parkedAfter = (await ch.checkQueue('inventory.commands.parking')).messageCount;
const live = (await ch.checkQueue('inventory.commands')).messageCount;
t.check('poison message parked in the DLQ', parkedAfter > parkedBefore, `${parkedBefore} -> ${parkedAfter}`);
t.check('live queue drained back to empty', live === 0, `${live} messages`);

const survivor = await waitForTerminal((await placeOrder({ customerId: 'chaos-after-poison', items: ORDER_ITEMS })).id);
t.check('a healthy order still completes afterwards', survivor.status === 'CONFIRMED', survivor.status);

await ch.close();
await conn.close();
await db.end();
process.exit(t.summary() ? 0 : 1);
