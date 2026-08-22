import '@asynccheck/shared/tracing';
import { startService, handleOnce, enqueue, createEvent, EVENTS, logger } from '@asynccheck/shared';

const QUEUE = 'inventory.commands';
const CONSUMER = 'inventory-service';
const SOURCE = 'inventory-service';

/**
 * Reserve stock for an order.
 *
 * All line items move inside a SAVEPOINT: if any SKU is short, the partial
 * reservation is rolled back to the savepoint while the surrounding transaction
 * (which holds the idempotency claim and the outgoing rejection message) still
 * commits. Rows are touched in SKU order so two concurrent orders over the same
 * SKUs queue up instead of deadlocking.
 */
async function reserve(client, event) {
  const { orderId, items, simulate } = event.payload;

  if (simulate === 'inventory_failure') {
    return { ok: false, reason: 'simulated_inventory_failure' };
  }

  await client.query('SAVEPOINT reserve');
  const sorted = [...items].sort((a, b) => a.sku.localeCompare(b.sku));

  for (const item of sorted) {
    const { rowCount } = await client.query(
      `UPDATE products
          SET on_hand = on_hand - $2, reserved = reserved + $2, updated_at = now()
        WHERE sku = $1 AND on_hand >= $2`,
      [item.sku, item.quantity],
    );
    if (rowCount !== 1) {
      await client.query('ROLLBACK TO SAVEPOINT reserve');
      const { rows } = await client.query('SELECT on_hand FROM products WHERE sku = $1', [item.sku]);
      return {
        ok: false,
        reason: rows.length ? 'insufficient_stock' : 'unknown_sku',
        sku: item.sku,
        requested: item.quantity,
        available: rows[0]?.on_hand ?? 0,
      };
    }
    await client.query(
      `INSERT INTO reservations (order_id, sku, quantity, status)
       VALUES ($1, $2, $3, 'RESERVED')
       ON CONFLICT (order_id, sku) DO NOTHING`,
      [orderId, item.sku, item.quantity],
    );
  }

  await client.query('RELEASE SAVEPOINT reserve');
  return { ok: true };
}

/**
 * Compensating transaction. Deliberately tolerant: releasing an order that was
 * never reserved (or was already released) is a success, not an error, because
 * a compensation must be safe to replay.
 */
async function release(client, orderId) {
  const { rows } = await client.query(
    `UPDATE reservations
        SET status = 'RELEASED', released_at = now()
      WHERE order_id = $1 AND status = 'RESERVED'
      RETURNING sku, quantity`,
    [orderId],
  );

  for (const row of rows.sort((a, b) => a.sku.localeCompare(b.sku))) {
    await client.query(
      `UPDATE products
          SET on_hand = on_hand + $2, reserved = GREATEST(reserved - $2, 0), updated_at = now()
        WHERE sku = $1`,
      [row.sku, row.quantity],
    );
  }
  return rows;
}

await startService({
  name: 'inventory-service',
  migrationsDir: new URL('../migrations', import.meta.url).pathname,
  setup: ({ pool, relay }) => ({
    consumers: [
      {
        queue: QUEUE,
        bindings: [EVENTS.INVENTORY_RESERVE, EVENTS.INVENTORY_RELEASE],
        handler: async (event) => {
          const outcome = await handleOnce(pool, { consumer: CONSUMER, event, queue: QUEUE }, async (client) => {
            const orderId = event.payload.orderId ?? event.correlationId;

            if (event.type === EVENTS.INVENTORY_RESERVE) {
              const result = await reserve(client, event);
              const reply = result.ok
                ? createEvent({
                    type: EVENTS.INVENTORY_RESERVED,
                    correlationId: event.correlationId,
                    causationId: event.id,
                    source: SOURCE,
                    payload: { orderId, reservationId: orderId, items: event.payload.items },
                  })
                : createEvent({
                    type: EVENTS.INVENTORY_REJECTED,
                    correlationId: event.correlationId,
                    causationId: event.id,
                    source: SOURCE,
                    payload: { orderId, ...result, ok: undefined },
                  });
              await enqueue(client, reply);
              logger.info(result.ok ? 'stock reserved' : 'stock rejected', { order_id: orderId, ...result });
              return;
            }

            const released = await release(client, orderId);
            await enqueue(
              client,
              createEvent({
                type: EVENTS.INVENTORY_RELEASED,
                correlationId: event.correlationId,
                causationId: event.id,
                source: SOURCE,
                payload: { orderId, released: released.length },
              }),
            );
            logger.info('stock released', { order_id: orderId, lines: released.length });
          });

          if (outcome.status === 'processed') await relay.drain().catch(() => {});
        },
      },
    ],
    routes: (app, { pool }) => {
      app.get('/inventory', async (_req, res, next) => {
        try {
          const { rows } = await pool.query(
            'SELECT sku, name, price_cents, on_hand, reserved FROM products ORDER BY sku',
          );
          res.json({ products: rows });
        } catch (err) {
          next(err);
        }
      });

      // Operational endpoint used by the load test and the demo seed. A real
      // deployment would receive stock levels from a warehouse feed instead.
      app.post('/inventory/restock', async (req, res, next) => {
        try {
          const sku = String(req.body?.sku ?? '').toUpperCase();
          const setTo = req.body?.setTo;
          const quantity = req.body?.quantity;
          if (!sku) return res.status(400).json({ error: 'sku_required' });

          const { rows } = Number.isInteger(setTo)
            ? await pool.query(
                'UPDATE products SET on_hand = $2, updated_at = now() WHERE sku = $1 RETURNING sku, on_hand',
                [sku, setTo],
              )
            : await pool.query(
                'UPDATE products SET on_hand = on_hand + $2, updated_at = now() WHERE sku = $1 RETURNING sku, on_hand',
                [sku, Number(quantity) || 0],
              );
          if (!rows.length) return res.status(404).json({ error: 'unknown_sku', sku });
          res.json(rows[0]);
        } catch (err) {
          next(err);
        }
      });

      app.get('/inventory/reservations/:orderId', async (req, res, next) => {
        try {
          const { rows } = await pool.query(
            'SELECT sku, quantity, status, created_at, released_at FROM reservations WHERE order_id = $1 ORDER BY sku',
            [req.params.orderId],
          );
          res.json({ orderId: req.params.orderId, reservations: rows });
        } catch (err) {
          next(err);
        }
      });
    },
  }),
});
