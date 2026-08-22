# Architecture

## Services

| Service | Owns | Consumes | Emits |
|---|---|---|---|
| **order-service** | orders, order_items, saga_steps | `order.saga` queue — every reply from the other services | `order.created`, `inventory.reserve`, `payment.charge`, `shipping.schedule`, compensating commands, `order.confirmed`, `order.failed` |
| **inventory-service** | products, reservations | `inventory.reserve`, `inventory.release` | `inventory.reserved`, `inventory.rejected`, `inventory.released` |
| **payment-service** | payments, refunds | `payment.charge`, `payment.refund` | `payment.completed`, `payment.failed`, `payment.refunded` |
| **shipping-service** | shipments | `shipping.schedule`, `shipping.cancel` | `shipping.scheduled`, `shipping.failed`, `shipping.cancelled` |
| **notification-service** | notifications | `order.created`, `order.confirmed`, `order.failed`, `payment.failed`, `shipping.scheduled` | — (leaf) |

Each service connects to **its own database with its own credentials**. No service can read
another's tables; the only way state crosses a boundary is a message.

## Message flow

```mermaid
flowchart TB
    client([Client]) -->|POST /orders| order[order-service<br/>API + saga orchestrator]
    order -->|publish| ex{{orders.events<br/>topic exchange}}

    ex -->|inventory.*| invq[[inventory.commands]]
    ex -->|payment.*| payq[[payment.commands]]
    ex -->|shipping.*| shipq[[shipping.commands]]
    ex -->|order.* / *.failed / shipping.scheduled| notq[[notification.events]]
    ex -->|replies| sagaq[[order.saga]]

    invq --> inv[inventory-service]
    payq --> pay[payment-service]
    shipq --> ship[shipping-service]
    notq --> notif[notification-service]
    sagaq --> order

    inv -->|inventory.reserved / rejected / released| ex
    pay -->|payment.completed / failed / refunded| ex
    ship -->|shipping.scheduled / failed / cancelled| ex

    order --- odb[(order_db)]
    inv --- idb[(inventory_db)]
    pay --- pdb[(payment_db)]
    ship --- sdb[(shipping_db)]
    notif --- ndb[(notification_db)]
```

## Happy path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant Q as RabbitMQ
    participant I as inventory-service
    participant P as payment-service
    participant S as shipping-service
    participant N as notification-service

    C->>O: POST /orders
    Note over O: one transaction:<br/>order + saga_steps + outbox rows
    O-->>C: 202 Accepted { id, status: AWAITING_INVENTORY }
    O->>Q: order.created, inventory.reserve
    Q->>N: order.created
    Q->>I: inventory.reserve
    Note over I: SAVEPOINT, decrement on_hand,<br/>insert reservation
    I->>Q: inventory.reserved
    Q->>O: inventory.reserved
    Note over O: step 1 COMPLETED → AWAITING_PAYMENT
    O->>Q: payment.charge
    Q->>P: payment.charge
    P->>Q: payment.completed
    Q->>O: payment.completed
    Note over O: step 2 COMPLETED → AWAITING_SHIPMENT
    O->>Q: shipping.schedule
    Q->>S: shipping.schedule
    S->>Q: shipping.scheduled
    Q->>N: shipping.scheduled
    Q->>O: shipping.scheduled
    Note over O: step 3 COMPLETED → CONFIRMED
    O->>Q: order.confirmed
    Q->>N: order.confirmed
    C->>O: GET /orders/:id → CONFIRMED
```

## Compensation: payment declines

Only inventory has run, so exactly one compensating command is issued.

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant Q as RabbitMQ
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service

    O->>Q: payment.charge
    Q->>P: payment.charge
    Note over P: gateway declines (card_declined)
    P->>Q: payment.failed
    Q->>N: payment.failed
    Q->>O: payment.failed
    Note over O: step 2 FAILED → COMPENSATING<br/>highest completed step = RESERVE_INVENTORY
    O->>Q: inventory.release
    Q->>I: inventory.release
    Note over I: on_hand restored, reservation RELEASED
    I->>Q: inventory.released
    Q->>O: inventory.released
    Note over O: nothing left to undo → FAILED
    O->>Q: order.failed
    Q->>N: order.failed
```

## Compensation: carrier fails after the card was charged

The interesting case — money has already moved, so the rollback runs in strict reverse
order: **refund first, release second**, one hop at a time.

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant Q as RabbitMQ
    participant S as shipping-service
    participant P as payment-service
    participant I as inventory-service

    O->>Q: shipping.schedule
    Q->>S: shipping.schedule
    Note over S: no_carrier_capacity
    S->>Q: shipping.failed
    Q->>O: shipping.failed
    Note over O: step 3 FAILED → COMPENSATING
    O->>Q: payment.refund
    Q->>P: payment.refund
    P->>Q: payment.refunded
    Q->>O: payment.refunded
    Note over O: step 2 COMPENSATED,<br/>next undo = step 1
    O->>Q: inventory.release
    Q->>I: inventory.release
    I->>Q: inventory.released
    Q->>O: inventory.released
    Note over O: FAILED — customer refunded, stock back on the shelf
```

## Saga state machine

```mermaid
stateDiagram-v2
    [*] --> AWAITING_INVENTORY: POST /orders
    AWAITING_INVENTORY --> AWAITING_PAYMENT: inventory.reserved
    AWAITING_INVENTORY --> FAILED: inventory.rejected
    AWAITING_PAYMENT --> AWAITING_SHIPMENT: payment.completed
    AWAITING_PAYMENT --> COMPENSATING: payment.failed
    AWAITING_SHIPMENT --> CONFIRMED: shipping.scheduled
    AWAITING_SHIPMENT --> COMPENSATING: shipping.failed
    COMPENSATING --> COMPENSATING: next compensation (reverse seq order)
    COMPENSATING --> FAILED: nothing left to undo
    CONFIRMED --> [*]
    FAILED --> [*]
```

`decide(snapshot, event)` in `services/order-service/src/saga.js` is a pure function of
(saga state, inbound event) and returns `null` for any event that must not move the saga —
a reply for a step already settled, or anything at all once the order is terminal.

## Retry and dead-letter topology

```mermaid
flowchart LR
    ex{{orders.events}} --> q[[inventory.commands]]
    q -->|handler throws<br/>attempt < max| rx{{orders.retry}}
    rx --> t1[[inventory.commands.retry.1000ms]]
    rx --> t2[[inventory.commands.retry.2000ms]]
    rx --> t3[[inventory.commands.retry.4000ms]]
    t1 -->|TTL expires| rq{{orders.requeue}}
    t2 -->|TTL expires| rq
    t3 -->|TTL expires| rq
    rq --> q
    q -->|attempt = max| pk{{orders.parking}}
    pk --> dlq[[inventory.commands.parking]]
```

* A failed handler **republishes** the message into the delay tier matching its attempt
  count and acks the original, so the delay is the broker's `x-message-ttl` — nothing
  sleeps in application code and a restart does not lose in-flight retries.
* Backoff is exponential (1s, 2s, 4s, … capped at 60s). One queue per tier avoids the
  head-of-line blocking a shared per-message-TTL queue would suffer.
* The delay is encoded in the *queue name* because queue arguments are immutable: retuning
  `AMQP_RETRY_DELAY_MS` declares new tiers instead of failing to redeclare existing ones.
* After `AMQP_MAX_ATTEMPTS` the message is parked in `<queue>.parking` and acked, so one
  poison message never blocks the queue behind it.

## Event envelope

```jsonc
{
  "id": "0f4c…",              // idempotency key — unique per message
  "type": "payment.charge",   // also the routing key
  "version": 1,
  "correlationId": "9ab1…",   // the order id: one saga, one trace, one correlation id
  "causationId": "7d2e…",     // the message that caused this one
  "source": "order-service",
  "occurredAt": "2026-08-22T13:04:11.626Z",
  "payload": { }
}
```

W3C `traceparent` travels in the AMQP headers, not the body, so the consumer span can be
parented to the publisher span across the queue.
