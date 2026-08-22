# Design decisions

Short records of the choices that shaped this system, and what each one costs.

---

## 1. Consumers are idempotent because delivery is at-least-once

**Problem.** RabbitMQ guarantees at-least-once delivery, not exactly-once. A consumer that
crashes after doing its work but before acking will see the same message again. So will a
consumer whose ack is lost, or one whose publisher retried. "Charge the card" running twice
is a real incident, not a hypothetical.

**Decision.** Every consumer records the envelope's `event_id` in a `processed_events`
ledger **inside the same database transaction as its business write**:

```sql
INSERT INTO processed_events (event_id, consumer, event_type, correlation_id)
VALUES ($1, $2, $3, $4)
ON CONFLICT (event_id, consumer) DO NOTHING
```

Zero rows affected means "already handled" — the handler is skipped and the message acked.
Because the claim and the work commit or roll back together, at-least-once *delivery*
becomes effectively-once *processing* without any distributed-transaction machinery.

The primary key is `(event_id, consumer)`, not `event_id`: a fan-out message legitimately
reaches several services, and each must process it once.

**Second line of defence.** The orchestrator's `decide()` also refuses transitions that
don't apply to the current state — a `payment.completed` for an order whose payment step is
already `COMPLETED` returns `null`. That catches a *distinct* message that repeats a
transition, which the event-id ledger cannot see.

**Cost.** One extra INSERT per message, and the ledger grows forever without a retention
job (see *Limitations*).

**Verified by** `scripts/chaos.js` drills 1 and 2, and by running the whole load test with
`CHAOS_DUPLICATE_PUBLISH_RATE=1` — every message published twice, 1,922 duplicates dropped,
zero double-charges, zero double-decrements.

---

## 2. A transactional outbox, not "write then publish"

**Problem.** A handler that commits its database write and *then* publishes has a dual-write
problem: crash in between and the state change exists with no message. In a saga that means
an order stranded forever in `AWAITING_PAYMENT` — the worst failure mode in the system,
because nothing retries it.

**Decision.** Outgoing messages are INSERTed into an `outbox` table in the same transaction
as the domain write. A relay polls unpublished rows (`FOR UPDATE SKIP LOCKED`, ordered by
id), publishes them, and marks them sent. Crash anywhere and the relay republishes on
restart.

If the process dies after publishing but before the `UPDATE`, the message is published
twice — which is exactly what decision 1 makes harmless. The design deliberately trades
"exactly once" for "never lost, duplicates are safe".

**Cost.** One extra table and a poll loop; publish is asynchronous to the commit. Handlers
call `relay.drain()` after committing so the common case doesn't wait for the next tick.

---

## 3. Orchestration, not choreography

**Problem.** With every service reacting to every other service's events, "what state is
this order in and what still needs undoing?" has no single answer — it is spread across
five databases.

**Decision.** The order service owns the saga. It holds `saga_steps` (one row per step, with
`seq`, status and the detail a compensation will need), issues each command, and consumes
every reply. Compensation walks completed steps in reverse `seq` order, one hop at a time.

Concurrent replies for the same order are serialised by `SELECT … FOR UPDATE` on the order
row, so two replies can never interleave and produce a lost update.

**Trade-off.** The orchestrator is a coupling point and a hot spot — the price of being able
to answer "where is order X?" with one query. Choreography would spread that state across
five services and make rollback ordering emergent instead of explicit. For a system whose
central problem *is* rollback ordering, explicit wins.

---

## 4. A database per service, with per-service credentials

Each service gets its own database *and its own PostgreSQL role*
(`infra/postgres/init.sql`). `payment_svc` cannot read `inventory_db` even by accident.

This is the difference between a real service boundary and five modules sharing a schema:
it forces every cross-service read to be a message, which is what makes the failure modes in
this project genuine rather than simulated.

**Cost.** No cross-service joins and no foreign keys across boundaries; consistency is
eventual and must be *audited* rather than assumed — hence `scripts/reconcile.js`.

---

## 5. Retry in the broker, with a queue per delay tier

**Problem.** A handler failure needs a delayed retry. `setTimeout` in the consumer loses the
retry on restart; requeueing immediately spins the CPU; a single retry queue with a
per-queue TTL can only express one delay, and per-*message* TTL in a shared queue suffers
head-of-line blocking (RabbitMQ only expires messages at the head).

**Decision.** One retry queue per delay tier (`<queue>.retry.1000ms`, `.2000ms`, `.4000ms`,
…), each with its own `x-message-ttl` dead-lettering back onto the live queue. A failed
handler republishes into the tier matching its attempt count and acks the original. Backoff
is exponential, capped at 60s. After `AMQP_MAX_ATTEMPTS` the message is parked in
`<queue>.parking`.

Encoding the delay in the queue *name* also sidesteps a sharp edge found while building
this: queue arguments are immutable, so redeclaring an existing retry queue with a different
TTL fails with `PRECONDITION_FAILED` and takes the consumer down. Tuning the delay now
declares new tiers instead.

**Cost.** More queues to look at in the management UI, and the attempt counter is an
explicit `x-attempts` header rather than RabbitMQ's `x-death` (a republished message carries
no death record for its own queue).

---

## 6. Trace context on the message, spans created by hand

amqplib auto-instrumentation is switched off. `broker.js` injects W3C `traceparent` into the
AMQP headers on publish and extracts it on consume, creating a CONSUMER span parented to the
publisher's span. That is what makes one order render as a **single Jaeger trace across all
five services** instead of five disconnected traces.

The outbox stores the publishing transaction's trace context alongside the message, so a
message relayed after a restart still lands in the right trace.

**Verified by** `scripts/verify-tracing.js`: it stands in for Jaeger's OTLP collector,
places one order, and asserts a single trace id covers all five services with the consumer
spans linked across the queue.

---

## 7. Failure injection is a first-class feature

`simulate: "payment_failure" | "shipping_failure" | "inventory_failure"` on the order body
gives deterministic, reproducible failure paths for the demo and the acceptance suite;
`PAYMENT_FAILURE_RATE` / `SHIPPING_FAILURE_RATE` give random failure under load;
`CHAOS_DUPLICATE_PUBLISH_RATE` and `CHAOS_HANDLER_FAILURE_RATE` attack the delivery
guarantees themselves.

An architecture whose whole justification is failure handling has to be *demonstrable*
under failure, not just described as handling it.
