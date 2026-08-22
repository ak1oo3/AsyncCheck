import '@asynccheck/shared/tracing';
import { startService, handleOnce, EVENTS, logger } from '@asynccheck/shared';

const QUEUE = 'notification.events';
const CONSUMER = 'notification-service';

const money = (cents, currency = 'USD') => `${(cents / 100).toFixed(2)} ${currency}`;

/**
 * Pure rendering: event -> message. The notification service is a leaf, so it
 * publishes nothing and needs no outbox -- but it still records every event id
 * it has handled, because "send the customer a second confirmation email" is
 * exactly the kind of damage a redelivered message does.
 */
const TEMPLATES = {
  [EVENTS.ORDER_CREATED]: (p) => ({
    template: 'order_received',
    subject: `We got your order ${short(p.orderId)}`,
    body: `Thanks! We are processing ${p.items?.length ?? 0} item(s) totalling ${money(p.totalCents, p.currency)}.`,
  }),
  [EVENTS.ORDER_CONFIRMED]: (p) => ({
    template: 'order_confirmed',
    subject: `Order ${short(p.orderId)} confirmed`,
    body: `Paid ${money(p.totalCents, p.currency)}. Shipping with ${p.carrier}, tracking ${p.trackingNo}.`,
  }),
  [EVENTS.ORDER_FAILED]: (p) => ({
    template: 'order_failed',
    subject: `Order ${short(p.orderId)} could not be completed`,
    body: `Reason: ${p.reason}. Anything already charged or reserved has been rolled back (${
      (p.compensated ?? []).join(', ') || 'nothing to roll back'
    }).`,
  }),
  [EVENTS.PAYMENT_FAILED]: (p) => ({
    template: 'payment_failed',
    subject: `Payment problem on order ${short(p.orderId)}`,
    body: `Your card was not charged (${p.reason}).`,
  }),
  [EVENTS.SHIPPING_SCHEDULED]: (p) => ({
    template: 'shipment_scheduled',
    subject: `Order ${short(p.orderId)} is on its way`,
    body: `${p.carrier} picked it up. Tracking: ${p.trackingNo}.`,
  }),
};

function short(id) {
  return String(id ?? '').slice(0, 8);
}

await startService({
  name: 'notification-service',
  migrationsDir: new URL('../migrations', import.meta.url).pathname,
  setup: ({ pool }) => ({
    consumers: [
      {
        queue: QUEUE,
        bindings: Object.keys(TEMPLATES),
        handler: async (event) => {
          await handleOnce(pool, { consumer: CONSUMER, event, queue: QUEUE }, async (client) => {
            const render = TEMPLATES[event.type];
            if (!render) return;
            const message = render(event.payload ?? {});
            const orderId = event.payload?.orderId ?? event.correlationId;

            await client.query(
              `INSERT INTO notifications (order_id, customer_id, channel, template, subject, body)
               VALUES ($1, $2, 'email', $3, $4, $5)`,
              [orderId, event.payload?.customerId ?? null, message.template, message.subject, message.body],
            );

            // A real deployment swaps this line for an SES/Twilio call.
            logger.info('notification sent', {
              order_id: orderId, template: message.template, subject: message.subject,
            });
          });
        },
      },
    ],
    routes: (app, { pool }) => {
      app.get('/notifications', async (req, res, next) => {
        try {
          const limit = Math.min(Number(req.query.limit) || 25, 200);
          const { rows } = await pool.query(
            `SELECT order_id, template, subject, body, created_at
               FROM notifications
              WHERE ($1::text IS NULL OR order_id = $1)
              ORDER BY id DESC LIMIT $2`,
            [req.query.orderId ?? null, limit],
          );
          res.json({ count: rows.length, notifications: rows });
        } catch (err) {
          next(err);
        }
      });
    },
  }),
});
