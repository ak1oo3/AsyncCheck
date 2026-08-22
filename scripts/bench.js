#!/usr/bin/env node
/**
 * Load driver. Fires N orders at concurrency C, waits for every saga to reach a
 * terminal state, then reports:
 *   - API latency (time to accept the order and hand back a 202)
 *   - saga latency (order.created -> CONFIRMED/FAILED, measured server-side from
 *     the order row, so it excludes this script's polling overhead)
 *   - throughput, and the duplicate/retry/park counters from every service
 *
 * Usage: node scripts/bench.js [orders] [concurrency]
 */
import {
  GATEWAY, INVENTORY, PAYMENTS, SHIPPING, NOTIFICATIONS,
  json, waitForHealth, sleep, percentile, scrapeMetric, ORDER_ITEMS,
} from './lib.js';

const TOTAL = Number(process.argv[2] ?? process.env.BENCH_ORDERS ?? 500);
const CONCURRENCY = Number(process.argv[3] ?? process.env.BENCH_CONCURRENCY ?? 25);
const SERVICES = { order: GATEWAY, inventory: INVENTORY, payment: PAYMENTS, shipping: SHIPPING, notification: NOTIFICATIONS };

await waitForHealth(Object.values(SERVICES));

const before = {};
for (const [name, url] of Object.entries(SERVICES)) {
  before[name] = {
    duplicates: await scrapeMetric(url, 'events_duplicate_dropped_total'),
    retried: await scrapeMetric(url, 'events_retried_total'),
    parked: await scrapeMetric(url, 'events_parked_total'),
    consumed: await scrapeMetric(url, 'events_consumed_total'),
  };
}

// Top the warehouse up so the run measures the pipeline, not stock exhaustion.
for (const item of ORDER_ITEMS) {
  await json(`${INVENTORY}/inventory/restock`, {
    method: 'POST',
    body: JSON.stringify({ sku: item.sku, setTo: TOTAL * item.quantity + 50 }),
  });
}

console.log(`firing ${TOTAL} orders at concurrency ${CONCURRENCY}...`);
const apiLatencies = [];
const ids = [];
let failures = 0;

const startedAt = Date.now();
let cursor = 0;
await Promise.all(
  Array.from({ length: CONCURRENCY }, async () => {
    for (;;) {
      const index = cursor++;
      if (index >= TOTAL) return;
      const t0 = performance.now();
      try {
        const res = await json(`${GATEWAY}/orders`, {
          method: 'POST',
          body: JSON.stringify({ customerId: `bench-${index % 50}`, items: ORDER_ITEMS }),
        });
        apiLatencies.push(performance.now() - t0);
        if (res.status === 202) ids.push(res.body.id);
        else failures += 1;
      } catch {
        failures += 1;
      }
    }
  }),
);
const acceptedAt = Date.now();
console.log(`accepted ${ids.length} orders in ${((acceptedAt - startedAt) / 1000).toFixed(2)}s, draining sagas...`);

// Wait for the whole batch to settle, polling the cheap list endpoint.
const deadline = Date.now() + 300_000;
let pending = new Set(ids);
while (pending.size && Date.now() < deadline) {
  const { body } = await json(`${GATEWAY}/orders?limit=200&status=CONFIRMED`);
  for (const order of body.orders ?? []) pending.delete(order.id);
  const failedList = await json(`${GATEWAY}/orders?limit=200&status=FAILED`);
  for (const order of failedList.body.orders ?? []) pending.delete(order.id);
  if (pending.size) await sleep(250);
}
const drainedAt = Date.now();

// Server-side saga latency, straight from the order rows.
const sagaLatencies = [];
const outcomes = { CONFIRMED: 0, FAILED: 0, OTHER: 0 };
for (const id of ids) {
  const { body } = await json(`${GATEWAY}/orders/${id}`);
  if (!body?.createdAt) continue;
  outcomes[body.status] = (outcomes[body.status] ?? 0) + 1;
  sagaLatencies.push(new Date(body.updatedAt).getTime() - new Date(body.createdAt).getTime());
}

const after = {};
for (const [name, url] of Object.entries(SERVICES)) {
  after[name] = {
    duplicates: await scrapeMetric(url, 'events_duplicate_dropped_total'),
    retried: await scrapeMetric(url, 'events_retried_total'),
    parked: await scrapeMetric(url, 'events_parked_total'),
    consumed: await scrapeMetric(url, 'events_consumed_total'),
  };
}

const fmt = (n) => (n === null ? 'n/a' : `${n.toFixed(1)}ms`);
const acceptSecs = (acceptedAt - startedAt) / 1000;
const totalSecs = (drainedAt - startedAt) / 1000;
const delta = (name, key) => after[name][key] - before[name][key];
const sum = (key) => Object.keys(SERVICES).reduce((acc, name) => acc + delta(name, key), 0);

console.log(`
orders                 ${TOTAL} requested, ${ids.length} accepted, ${failures} rejected
concurrency            ${CONCURRENCY}
api latency            p50 ${fmt(percentile(apiLatencies, 50))}  p95 ${fmt(percentile(apiLatencies, 95))}  p99 ${fmt(percentile(apiLatencies, 99))}
ingest throughput      ${(ids.length / acceptSecs).toFixed(1)} orders/s over ${acceptSecs.toFixed(2)}s
saga latency (e2e)     p50 ${fmt(percentile(sagaLatencies, 50))}  p95 ${fmt(percentile(sagaLatencies, 95))}  p99 ${fmt(percentile(sagaLatencies, 99))}  max ${fmt(Math.max(...sagaLatencies))}
saga throughput        ${(sagaLatencies.length / totalSecs).toFixed(1)} orders/s end-to-end over ${totalSecs.toFixed(2)}s
outcomes               ${JSON.stringify(outcomes)}
still pending          ${pending.size}

messages consumed      ${sum('consumed')}
duplicates dropped     ${sum('duplicates')}
messages retried       ${sum('retried')}
messages parked        ${sum('parked')}
`);

const { body: stats } = await json(`${GATEWAY}/stats`);
console.log('gateway /stats:', JSON.stringify(stats, null, 2));
process.exit(pending.size ? 1 : 0);
