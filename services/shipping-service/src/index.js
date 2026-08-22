import '@asynccheck/shared/tracing';
import { randomUUID } from 'node:crypto';
import { startService, handleOnce, enqueue, createEvent, EVENTS, logger } from '@asynccheck/shared';

const QUEUE = 'shipping.commands';
const CONSUMER = 'shipping-service';
const SOURCE = 'shipping-service';

const CARRIERS = ['UPS', 'FEDEX', 'DHL'];
const FAILURE_RATE = Number(process.env.SHIPPING_FAILURE_RATE ?? 0);

/**
 * Booking a shipment is the last forward step, which makes it the interesting
 * failure: money has already moved, so a failure here forces the refund
 * compensation before the stock release.
 */
function book({ simulate }) {
  if (simulate === 'shipping_failure') return { ok: false, code: 'no_carrier_capacity' };
  if (FAILURE_RATE > 0 && Math.random() < FAILURE_RATE) return { ok: false, code: 'carrier_timeout' };
  return {
    ok: true,
    carrier: CARRIERS[Math.floor(Math.random() * CARRIERS.length)],
    trackingNo: `1Z${randomUUID().replace(/-/g, '').slice(0, 16).toUpperCase()}`,
  };
}

await startService({
  name: 'shipping-service',
  migrationsDir: new URL('../migrations', import.meta.url).pathname,
  setup: ({ pool, relay }) => ({
    consumers: [
      {
        queue: QUEUE,
        bindings: [EVENTS.SHIPPING_SCHEDULE, EVENTS.SHIPPING_CANCEL],
        handler: async (event) => {
          const outcome = await handleOnce(pool, { consumer: CONSUMER, event, queue: QUEUE }, async (client) => {
            const { orderId, simulate } = event.payload;

            if (event.type === EVENTS.SHIPPING_SCHEDULE) {
              const result = book({ simulate });
              await client.query(
                `INSERT INTO shipments (order_id, carrier, tracking_no, status, failure_code)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (order_id) DO UPDATE
                   SET status = EXCLUDED.status,
                       carrier = EXCLUDED.carrier,
                       tracking_no = COALESCE(EXCLUDED.tracking_no, shipments.tracking_no),
                       failure_code = EXCLUDED.failure_code,
                       updated_at = now()`,
                [
                  orderId,
                  result.carrier ?? 'NONE',
                  result.trackingNo ?? null,
                  result.ok ? 'SCHEDULED' : 'FAILED',
                  result.ok ? null : result.code,
                ],
              );

              await enqueue(
                client,
                createEvent({
                  type: result.ok ? EVENTS.SHIPPING_SCHEDULED : EVENTS.SHIPPING_FAILED,
                  correlationId: event.correlationId,
                  causationId: event.id,
                  source: SOURCE,
                  payload: result.ok
                    ? { orderId, carrier: result.carrier, trackingNo: result.trackingNo }
                    : { orderId, reason: result.code },
                }),
              );
              logger.info(result.ok ? 'shipment scheduled' : 'shipment failed', {
                order_id: orderId, carrier: result.carrier ?? null, code: result.code ?? null,
              });
              return;
            }

            const { rowCount } = await client.query(
              `UPDATE shipments SET status = 'CANCELLED', updated_at = now()
                WHERE order_id = $1 AND status = 'SCHEDULED'`,
              [orderId],
            );
            await enqueue(
              client,
              createEvent({
                type: EVENTS.SHIPPING_CANCELLED,
                correlationId: event.correlationId,
                causationId: event.id,
                source: SOURCE,
                payload: { orderId, cancelled: rowCount > 0 },
              }),
            );
            logger.info('shipment cancelled', { order_id: orderId, cancelled: rowCount > 0 });
          });

          if (outcome.status === 'processed') await relay.drain().catch(() => {});
        },
      },
    ],
    routes: (app, { pool }) => {
      app.get('/shipments/:orderId', async (req, res, next) => {
        try {
          const { rows } = await pool.query('SELECT * FROM shipments WHERE order_id = $1', [req.params.orderId]);
          if (!rows.length) return res.status(404).json({ error: 'shipment_not_found' });
          res.json(rows[0]);
        } catch (err) {
          next(err);
        }
      });
      app.get('/shipments', async (_req, res, next) => {
        try {
          const { rows } = await pool.query('SELECT status, count(*)::int AS n FROM shipments GROUP BY status');
          res.json({ byStatus: rows });
        } catch (err) {
          next(err);
        }
      });
    },
  }),
});
