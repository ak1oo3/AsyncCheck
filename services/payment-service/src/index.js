import '@asynccheck/shared/tracing';
import { randomUUID } from 'node:crypto';
import { startService, handleOnce, enqueue, createEvent, EVENTS, logger } from '@asynccheck/shared';

const QUEUE = 'payment.commands';
const CONSUMER = 'payment-service';
const SOURCE = 'payment-service';

const LIMIT_CENTS = Number(process.env.PAYMENT_LIMIT_CENTS ?? 500000);
const FAILURE_RATE = Number(process.env.PAYMENT_FAILURE_RATE ?? 0);
const LATENCY_MS = Number(process.env.PAYMENT_LATENCY_MS ?? 0);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Stand-in for a card processor. Three ways to make it decline, all of which
 * exercise the same compensation path:
 *   simulate: "payment_failure" on the order  -> deterministic, used by the demo
 *   amount over PAYMENT_LIMIT_CENTS           -> deterministic, business rule
 *   PAYMENT_FAILURE_RATE                      -> random, used by load tests
 */
async function authorize({ amountCents, simulate }) {
  if (LATENCY_MS > 0) await sleep(LATENCY_MS);
  if (simulate === 'payment_failure') return { ok: false, code: 'card_declined' };
  if (amountCents > LIMIT_CENTS) return { ok: false, code: 'limit_exceeded' };
  if (FAILURE_RATE > 0 && Math.random() < FAILURE_RATE) return { ok: false, code: 'issuer_unavailable' };
  return { ok: true, providerRef: `ch_${randomUUID().replace(/-/g, '').slice(0, 20)}` };
}

await startService({
  name: 'payment-service',
  migrationsDir: new URL('../migrations', import.meta.url).pathname,
  setup: ({ pool, relay }) => ({
    consumers: [
      {
        queue: QUEUE,
        bindings: [EVENTS.PAYMENT_CHARGE, EVENTS.PAYMENT_REFUND],
        handler: async (event) => {
          const outcome = await handleOnce(pool, { consumer: CONSUMER, event, queue: QUEUE }, async (client) => {
            const { orderId, customerId, amountCents, currency = 'USD', simulate } = event.payload;

            if (event.type === EVENTS.PAYMENT_CHARGE) {
              const result = await authorize({ amountCents, simulate });

              await client.query(
                `INSERT INTO payments (order_id, customer_id, amount_cents, currency, status, provider_ref, failure_code)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 ON CONFLICT (order_id) DO UPDATE
                   SET status = EXCLUDED.status,
                       provider_ref = COALESCE(EXCLUDED.provider_ref, payments.provider_ref),
                       failure_code = EXCLUDED.failure_code,
                       updated_at = now()`,
                [
                  orderId,
                  customerId ?? 'unknown',
                  amountCents,
                  currency,
                  result.ok ? 'CAPTURED' : 'DECLINED',
                  result.providerRef ?? null,
                  result.ok ? null : result.code,
                ],
              );

              await enqueue(
                client,
                createEvent({
                  type: result.ok ? EVENTS.PAYMENT_COMPLETED : EVENTS.PAYMENT_FAILED,
                  correlationId: event.correlationId,
                  causationId: event.id,
                  source: SOURCE,
                  payload: result.ok
                    ? { orderId, amountCents, currency, providerRef: result.providerRef }
                    : { orderId, amountCents, currency, reason: result.code },
                }),
              );
              logger.info(result.ok ? 'payment captured' : 'payment declined', {
                order_id: orderId, amount_cents: amountCents, code: result.code ?? null,
              });
              return;
            }

            // Compensation: refund. Safe to replay -- the unique constraint on
            // refunds.order_id means a repeat is a no-op, and the reply is sent
            // either way so the saga can keep unwinding.
            const { rows } = await client.query(
              `UPDATE payments SET status = 'REFUNDED', updated_at = now()
                WHERE order_id = $1 AND status = 'CAPTURED'
                RETURNING amount_cents, provider_ref`,
              [orderId],
            );
            const refunded = rows.length > 0;
            if (refunded) {
              await client.query(
                `INSERT INTO refunds (order_id, amount_cents, provider_ref) VALUES ($1, $2, $3)
                 ON CONFLICT (order_id) DO NOTHING`,
                [orderId, rows[0].amount_cents, rows[0].provider_ref],
              );
            }

            await enqueue(
              client,
              createEvent({
                type: EVENTS.PAYMENT_REFUNDED,
                correlationId: event.correlationId,
                causationId: event.id,
                source: SOURCE,
                payload: { orderId, refunded, amountCents: rows[0]?.amount_cents ?? 0 },
              }),
            );
            logger.info('refund processed', { order_id: orderId, refunded });
          });

          if (outcome.status === 'processed') await relay.drain().catch(() => {});
        },
      },
    ],
    routes: (app, { pool }) => {
      app.get('/payments/:orderId', async (req, res, next) => {
        try {
          const { rows } = await pool.query('SELECT * FROM payments WHERE order_id = $1', [req.params.orderId]);
          if (!rows.length) return res.status(404).json({ error: 'payment_not_found' });
          res.json(rows[0]);
        } catch (err) {
          next(err);
        }
      });
      app.get('/payments', async (_req, res, next) => {
        try {
          const { rows } = await pool.query(
            'SELECT status, count(*)::int AS n, sum(amount_cents)::bigint AS cents FROM payments GROUP BY status',
          );
          res.json({ byStatus: rows, gateway: { limitCents: LIMIT_CENTS, failureRate: FAILURE_RATE } });
        } catch (err) {
          next(err);
        }
      });
    },
  }),
});
