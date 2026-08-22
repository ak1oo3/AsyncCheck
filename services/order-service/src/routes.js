import { HttpError, withTransaction } from '@asynccheck/shared';
import { createOrder, getOrder } from './repository.js';

const SKU_RE = /^[A-Z0-9][A-Z0-9-]{2,31}$/;
const SIMULATE = new Set(['payment_failure', 'shipping_failure', 'inventory_failure']);

function parseOrderRequest(body) {
  if (!body || typeof body !== 'object') throw new HttpError(400, 'invalid_body', 'body must be a JSON object');

  const customerId = body.customerId;
  if (typeof customerId !== 'string' || !customerId.trim()) {
    throw new HttpError(400, 'invalid_customer', 'customerId is required');
  }

  if (!Array.isArray(body.items) || body.items.length === 0) {
    throw new HttpError(400, 'invalid_items', 'items must be a non-empty array');
  }
  if (body.items.length > 50) throw new HttpError(400, 'invalid_items', 'at most 50 line items');

  const seen = new Set();
  const items = body.items.map((raw, idx) => {
    const sku = String(raw?.sku ?? '').toUpperCase();
    if (!SKU_RE.test(sku)) throw new HttpError(400, 'invalid_sku', `items[${idx}].sku is invalid`);
    if (seen.has(sku)) throw new HttpError(400, 'duplicate_sku', `items[${idx}].sku is repeated`);
    seen.add(sku);

    const quantity = Number(raw.quantity);
    if (!Number.isInteger(quantity) || quantity < 1 || quantity > 1000) {
      throw new HttpError(400, 'invalid_quantity', `items[${idx}].quantity must be 1..1000`);
    }
    const unitPriceCents = Number(raw.unitPriceCents);
    if (!Number.isInteger(unitPriceCents) || unitPriceCents < 0) {
      throw new HttpError(400, 'invalid_price', `items[${idx}].unitPriceCents must be a non-negative integer`);
    }
    return { sku, quantity, unitPriceCents };
  });

  const simulate = body.simulate ?? null;
  if (simulate !== null && !SIMULATE.has(simulate)) {
    throw new HttpError(400, 'invalid_simulate', `simulate must be one of ${[...SIMULATE].join(', ')}`);
  }

  return { customerId: customerId.trim(), items, simulate };
}

export function registerRoutes(app, { pool, relay }) {
  app.post('/orders', async (req, res, next) => {
    try {
      const parsed = parseOrderRequest(req.body);
      const idempotencyKey = req.get('Idempotency-Key') ?? null;

      const result = await withTransaction(pool, (client) =>
        createOrder(client, { ...parsed, idempotencyKey }),
      );

      // Push the outbox immediately instead of waiting for the poll tick; the
      // periodic relay stays as the safety net if this call loses a race.
      relay.drain().catch(() => {});

      const order = await getOrder(pool, result.orderId);
      res.status(result.replayed ? 200 : 202).json({
        ...order,
        replayed: result.replayed,
        links: { self: `/orders/${result.orderId}` },
      });
    } catch (err) {
      next(err);
    }
  });

  app.get('/orders/:id', async (req, res, next) => {
    try {
      const order = await getOrder(pool, req.params.id);
      if (!order) throw new HttpError(404, 'order_not_found', `no order ${req.params.id}`);
      res.json(order);
    } catch (err) {
      if (err.code === '22P02') return next(new HttpError(400, 'invalid_id', 'id must be a uuid'));
      next(err);
    }
  });

  app.get('/orders', async (req, res, next) => {
    try {
      const limit = Math.min(Number(req.query.limit) || 25, 200);
      const status = req.query.status ? String(req.query.status).toUpperCase() : null;
      const { rows } = await pool.query(
        `SELECT id, customer_id, status, total_cents, failure_reason, created_at, updated_at
           FROM orders
          WHERE ($1::text IS NULL OR status = $1)
          ORDER BY created_at DESC
          LIMIT $2`,
        [status, limit],
      );
      res.json({
        count: rows.length,
        orders: rows.map((o) => ({
          id: o.id,
          customerId: o.customer_id,
          status: o.status,
          totalCents: o.total_cents,
          failureReason: o.failure_reason,
          createdAt: o.created_at,
          updatedAt: o.updated_at,
        })),
      });
    } catch (err) {
      next(err);
    }
  });

  /** Operational summary used by the smoke test, the bench script and the demo. */
  app.get('/stats', async (_req, res, next) => {
    try {
      const [statuses, timing, dedup, outbox] = await Promise.all([
        pool.query('SELECT status, count(*)::int AS n FROM orders GROUP BY status ORDER BY status'),
        pool.query(
          `SELECT count(*)::int AS completed,
                  round(avg(EXTRACT(EPOCH FROM (updated_at - created_at)) * 1000)::numeric, 1) AS avg_ms,
                  round((percentile_cont(0.95) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (updated_at - created_at)) * 1000))::numeric, 1) AS p95_ms
             FROM orders WHERE status IN ('CONFIRMED', 'FAILED')`,
        ),
        pool.query('SELECT count(*)::int AS n FROM processed_events'),
        pool.query('SELECT count(*)::int AS n FROM outbox WHERE published_at IS NULL'),
      ]);
      res.json({
        ordersByStatus: Object.fromEntries(statuses.rows.map((r) => [r.status, r.n])),
        sagaLatencyMs: {
          completed: timing.rows[0].completed,
          avg: timing.rows[0].avg_ms === null ? null : Number(timing.rows[0].avg_ms),
          p95: timing.rows[0].p95_ms === null ? null : Number(timing.rows[0].p95_ms),
        },
        processedEvents: dedup.rows[0].n,
        outboxPending: outbox.rows[0].n,
      });
    } catch (err) {
      next(err);
    }
  });
}

export { parseOrderRequest };
