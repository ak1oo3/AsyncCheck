import { randomUUID } from 'node:crypto';
import { createEvent, enqueue, EVENTS, metrics, logger } from '@asynccheck/shared';
import { STEPS, STATUS } from './saga.js';

const SOURCE = 'order-service';

export function totalCents(items) {
  return items.reduce((sum, i) => sum + i.quantity * i.unitPriceCents, 0);
}

/**
 * Creates the order, its saga ledger and the first command in ONE transaction.
 * The command leaves through the outbox, so an order can never exist without
 * the message that starts its saga.
 */
export async function createOrder(client, { customerId, items, simulate, idempotencyKey }) {
  if (idempotencyKey) {
    const { rows } = await client.query(
      'SELECT order_id FROM api_idempotency WHERE key = $1',
      [idempotencyKey],
    );
    if (rows.length) return { orderId: rows[0].order_id, replayed: true };
  }

  const orderId = randomUUID();
  const amount = totalCents(items);

  await client.query(
    `INSERT INTO orders (id, customer_id, status, total_cents, currency, simulate)
     VALUES ($1, $2, $3, $4, 'USD', $5)`,
    [orderId, customerId, STATUS.AWAITING_INVENTORY, amount, simulate ?? null],
  );

  for (const item of items) {
    await client.query(
      `INSERT INTO order_items (order_id, sku, quantity, unit_price_cents) VALUES ($1, $2, $3, $4)`,
      [orderId, item.sku, item.quantity, item.unitPriceCents],
    );
  }

  for (const step of STEPS) {
    await client.query(
      `INSERT INTO saga_steps (order_id, step, seq, status) VALUES ($1, $2, $3, 'PENDING')`,
      [orderId, step.name, step.seq],
    );
  }
  await client.query(
    `UPDATE saga_steps SET status = 'STARTED', started_at = now()
      WHERE order_id = $1 AND step = 'RESERVE_INVENTORY'`,
    [orderId],
  );

  if (idempotencyKey) {
    await client.query('INSERT INTO api_idempotency (key, order_id) VALUES ($1, $2)', [
      idempotencyKey,
      orderId,
    ]);
  }

  // order.created is the public fact; inventory.reserve is the saga's first
  // command. Both are queued transactionally with the rows above.
  await enqueue(
    client,
    createEvent({
      type: EVENTS.ORDER_CREATED,
      correlationId: orderId,
      source: SOURCE,
      payload: { orderId, customerId, items, totalCents: amount, currency: 'USD' },
    }),
  );
  await enqueue(
    client,
    createEvent({
      type: EVENTS.INVENTORY_RESERVE,
      correlationId: orderId,
      source: SOURCE,
      payload: { orderId, customerId, items, simulate: simulate ?? null },
    }),
  );

  return { orderId, replayed: false, amount };
}

/**
 * Loads the saga snapshot and takes a row lock on the order. Two replies for the
 * same order (say payment.completed and a redelivered inventory.reserved)
 * therefore apply one after the other, never interleaved.
 */
export async function lockSnapshot(client, orderId) {
  const { rows } = await client.query(
    `SELECT id, customer_id, status, total_cents, currency, simulate, failure_reason
       FROM orders WHERE id = $1 FOR UPDATE`,
    [orderId],
  );
  if (!rows.length) return null;
  const order = rows[0];

  const { rows: items } = await client.query(
    'SELECT sku, quantity, unit_price_cents FROM order_items WHERE order_id = $1 ORDER BY sku',
    [orderId],
  );
  const { rows: steps } = await client.query(
    'SELECT step, seq, status, detail FROM saga_steps WHERE order_id = $1 ORDER BY seq',
    [orderId],
  );

  return {
    status: order.status,
    order: {
      id: order.id,
      customerId: order.customer_id,
      totalCents: order.total_cents,
      currency: order.currency,
      simulate: order.simulate,
      failureReason: order.failure_reason,
      items: items.map((i) => ({ sku: i.sku, quantity: i.quantity, unitPriceCents: i.unit_price_cents })),
    },
    steps,
  };
}

/** Persists a decision from the saga state machine and queues its commands. */
export async function applyDecision(client, { snapshot, decision, causedBy }) {
  const orderId = snapshot.order.id;

  for (const update of decision.steps ?? []) {
    await client.query(
      `UPDATE saga_steps
          SET status = $3,
              detail = detail || $4::jsonb,
              updated_at = now(),
              started_at = COALESCE(started_at, now())
        WHERE order_id = $1 AND step = $2`,
      [orderId, update.step, update.status, JSON.stringify(update.detail ?? {})],
    );
  }

  await client.query(
    `UPDATE orders
        SET status = $2,
            failure_reason = COALESCE($3, failure_reason),
            updated_at = now()
      WHERE id = $1`,
    [orderId, decision.status, decision.failureReason ?? null],
  );

  for (const command of decision.emit ?? []) {
    await enqueue(
      client,
      createEvent({
        type: command.type,
        correlationId: orderId,
        causationId: causedBy?.id ?? null,
        source: SOURCE,
        payload: command.payload,
      }),
    );
  }

  if (decision.compensating) {
    metrics.compensations.inc({ step: decision.compensating });
  }

  if (decision.terminal) {
    metrics.sagaCompleted.inc({ outcome: decision.terminal });
    const { rows } = await client.query('SELECT created_at FROM orders WHERE id = $1', [orderId]);
    if (rows.length) {
      metrics.sagaDuration.observe(
        { outcome: decision.terminal },
        (Date.now() - new Date(rows[0].created_at).getTime()) / 1000,
      );
    }
    logger.info('saga finished', { order_id: orderId, outcome: decision.terminal });
  }
}

export async function getOrder(pool, orderId) {
  const { rows } = await pool.query(
    `SELECT id, customer_id, status, total_cents, currency, simulate, failure_reason, created_at, updated_at
       FROM orders WHERE id = $1`,
    [orderId],
  );
  if (!rows.length) return null;
  const order = rows[0];
  const { rows: items } = await pool.query(
    'SELECT sku, quantity, unit_price_cents FROM order_items WHERE order_id = $1 ORDER BY sku',
    [orderId],
  );
  const { rows: steps } = await pool.query(
    `SELECT step, seq, status, detail, started_at, updated_at
       FROM saga_steps WHERE order_id = $1 ORDER BY seq`,
    [orderId],
  );
  return {
    id: order.id,
    customerId: order.customer_id,
    status: order.status,
    totalCents: order.total_cents,
    currency: order.currency,
    failureReason: order.failure_reason,
    createdAt: order.created_at,
    updatedAt: order.updated_at,
    items: items.map((i) => ({ sku: i.sku, quantity: i.quantity, unitPriceCents: i.unit_price_cents })),
    saga: steps.map((s) => ({
      step: s.step,
      seq: s.seq,
      status: s.status,
      detail: s.detail,
      startedAt: s.started_at,
      updatedAt: s.updated_at,
    })),
  };
}
