# Measured results

All numbers below were produced by the scripts in this repository, on this hardware:

| | |
|---|---|
| Host | 4 vCPU, 15 GB RAM, Ubuntu 24.04 (container) |
| Runtime | Node.js 22, PostgreSQL 16, RabbitMQ 3.12 |
| Layout | all five services + broker + databases on one box; services run natively (`npm run dev`) against a local RabbitMQ and PostgreSQL, so the figures exclude container networking overhead |
| Durability | persistent messages, publisher confirms, `fsync` on (nothing turned off to flatter the numbers) |

Reproduce with `npm run up && npm run smoke && node scripts/bench.js 500 25`, or with the
native setup described in the README under *Running without Docker*.

---

## Single order, idle system

| Metric | Value |
|---|---|
| End-to-end saga latency (avg) | **56 ms** |
| End-to-end saga latency (p95) | **89 ms** |
| Messages per order | 9 |
| Database transactions per order | 12 across 5 databases |

The trace for one such order (`npm run verify:tracing`) — 38 spans, five services, one trace id:

```
  +    0.0ms   41.3ms  order-service         POST /orders
  +   23.0ms    1.4ms  order-service         order.created publish
  +   24.0ms    0.3ms  order-service         inventory.reserve publish
  +   29.0ms   27.2ms  inventory-service     inventory.commands process
  +   49.0ms    1.2ms  inventory-service     inventory.reserved publish
  +   52.0ms   12.7ms  order-service         order.saga process
  +   61.0ms    0.3ms  order-service         payment.charge publish
  +   65.0ms   14.3ms  payment-service       payment.commands process
  +   73.0ms    1.5ms  payment-service       payment.completed publish
  +   77.0ms   11.2ms  order-service         order.saga process
  +   84.0ms    0.4ms  order-service         shipping.schedule publish
  +   87.0ms   16.3ms  shipping-service      shipping.commands process
  +   96.0ms    1.6ms  shipping-service      shipping.scheduled publish
  +  100.0ms   11.0ms  order-service         order.saga process
  +  107.0ms    0.3ms  order-service         order.confirmed publish
  +  109.0ms    2.3ms  notification-service  notification.events process
```

## Sustained load

| Run | API p50 | API p95 | Saga p50 | Saga p95 | End-to-end throughput | Outcome |
|---|---|---|---|---|---|---|
| 200 orders @ 5 concurrent | 51 ms | 96 ms | 484 ms | 662 ms | **74.5 orders/s** | 200/200 confirmed |
| 300 orders @ 25 concurrent | 221 ms | 314 ms | 1,856 ms | 2,410 ms | **71.9 orders/s** | 300/300 confirmed |
| 500 orders @ 25 concurrent | 230 ms | 340 ms | 3,518 ms | 4,097 ms | **70.0 orders/s** | 500/500 confirmed |

Ingest (~104 orders/s) outruns end-to-end drain (~70 orders/s), so at concurrency 25 the
saga latency is mostly queue wait — the burst is absorbed by RabbitMQ rather than rejected,
which is the point of putting a broker in front of the pipeline. Steady-state latency
(concurrency 5) is the honest per-order number: **484 ms p50**.

## Under full chaos

200 orders at concurrency 10 with *every* failure knob on at once:

```
PAYMENT_FAILURE_RATE=0.25       25% of card authorisations decline
SHIPPING_FAILURE_RATE=0.25      25% of carrier bookings fail (after capture — forces refunds)
CHAOS_DUPLICATE_PUBLISH_RATE=1  every single message is published twice
CHAOS_HANDLER_FAILURE_RATE=0.05 5% of handler invocations throw before doing any work
```

| Metric | Result |
|---|---|
| Orders reaching a terminal state | **200 / 200** |
| Orders stuck mid-saga | **0** |
| Messages consumed | 4,071 |
| Duplicate messages detected and dropped | **1,922** |
| Messages retried through the delay tiers | **223** — all eventually succeeded |
| Messages parked in a dead-letter queue | **0** |
| Saga p50 / p95 | 1,857 ms / 2,707 ms |

Then `scripts/reconcile.js` audited every order against the other four services:

```
audited 118 confirmed and 82 failed orders
  PASS  no confirmed order is missing payment or shipment
  PASS  no failed order stranded money or stock
  PASS  no order stuck mid-saga

stock: SKU-CABLE=214/236r  SKU-KEYBOARD=132/118r  ...
```

Stock conservation holds exactly: 118 confirmed orders × 1 keyboard = 118 reserved, and
`on_hand 132 + reserved 118 = 250` = the seeded level. Every one of the 82 failed orders had
its money refunded or never captured, and its stock back on the shelf.

---

## The optimisation that mattered

The first working version took **9.3 seconds** for an order to cross the pipeline under
burst. Profiling pointed at the outbox relay, not the business logic: it awaited a publisher
confirm for **every message individually**, and each confirm is an fsync round trip to the
broker. The relay also skipped a drain entirely if one was already running, so a record
committed a millisecond too late waited for the next 200 ms poll tick.

Two changes, both in `packages/shared/src/outbox.js` and `broker.js`:

1. **Batch the confirms.** Publish the whole batch, then `waitForConfirms()` once, before
   marking anything published. Durability is unchanged — the broker still owns every message
   before the `UPDATE` commits — but one fsync round trip now covers up to 100 messages.
2. **Coalesce drains.** A drain requested while one is in flight sets a dirty flag and the
   running pass loops again, instead of the record waiting out a poll interval.

Same hardware, same script, 300 orders at concurrency 25, all 300 confirmed in both runs:

| | Per-message confirms | Batched confirms | Change |
|---|---|---|---|
| Saga latency p50 | 9,326 ms | **1,856 ms** | **5.0× faster** |
| Saga latency p95 | 10,387 ms | **2,410 ms** | 4.3× faster |
| End-to-end throughput | 26.0 orders/s | **71.9 orders/s** | **2.8× more** |
| API p50 | 83 ms | 221 ms | 2.7× slower |

The API regression is real and worth stating: with the pipeline no longer bottlenecked, the
relay competes with incoming requests for database connections, so `POST /orders` gets
slower while the thing customers actually wait for — the order actually completing — gets
five times faster. Raising `DB_POOL_MAX` recovers part of the ingest latency; the honest
summary is that the bottleneck moved from the broker round trip to the database pool.

## What these numbers are not

* One machine, no network between services, no replication. A real deployment adds
  inter-service latency and loses some of this.
* PostgreSQL and RabbitMQ are unturned defaults.
* The payment gateway is mocked with zero latency by default (`PAYMENT_LATENCY_MS`), so the
  saga latency here measures *this system's* overhead, not a real payment provider's.
