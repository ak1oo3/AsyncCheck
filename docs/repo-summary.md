# Repo summary

## GitHub "About" description (350 char limit)

> Event-driven order processing across 5 services: RabbitMQ saga with compensating
> transactions, idempotent consumers for at-least-once delivery, transactional outbox, and
> OpenTelemetry tracing. Node.js + PostgreSQL + Docker Compose.

Shorter variant, if you want it to fit on one line in search results:

> Saga-based order pipeline: 5 services, RabbitMQ, compensating transactions, idempotent
> consumers, distributed tracing.

## Suggested topics

`event-driven-architecture` · `saga-pattern` · `microservices` · `rabbitmq` · `distributed-systems`
· `idempotency` · `transactional-outbox` · `opentelemetry` · `nodejs` · `postgresql` · `docker-compose`

## Résumé bullet

> Architected an event-driven order processing system across 5 independent services using
> RabbitMQ and the saga pattern with compensating transactions; implemented idempotent
> consumers to handle at-least-once delivery guarantees and instrumented distributed tracing
> (OpenTelemetry/Jaeger) for full request-chain visibility.

Backed by numbers from `docs/benchmarks.md` if asked to elaborate:

* 200/200 orders reached a consistent terminal state with every message published twice,
  25% payment declines, 25% carrier failures and 5% injected handler crashes — 1,922
  duplicates dropped, 223 messages retried, 0 parked, 0 stranded payments or reservations.
* Cut end-to-end saga latency 5× (9.3s → 1.9s p50) and raised throughput 2.8× by batching
  publisher confirms in the outbox relay instead of confirming per message.

## Talking points for an interview

| Question | Where the answer lives |
|---|---|
| "What if a message is delivered twice?" | `packages/shared/src/idempotency.js`, drill 1–2 in `scripts/chaos.js` |
| "What if the payment service dies mid-order?" | `services/order-service/src/saga.js` (`rollback`), smoke scenarios 2–3 |
| "How do you avoid losing a message after a commit?" | `packages/shared/src/outbox.js` |
| "How do you stop one bad message blocking a queue?" | `packages/shared/src/topology.js`, drill 3 in `scripts/chaos.js` |
| "Orchestration or choreography, and why?" | `docs/decisions.md` §3 |
| "How do you debug a request across five services?" | `scripts/verify-tracing.js`, `docs/benchmarks.md` trace timeline |
| "Where was the bottleneck?" | `docs/benchmarks.md`, *The optimisation that mattered* |
