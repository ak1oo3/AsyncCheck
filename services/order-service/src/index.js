// Tracing must be the first import so the OpenTelemetry instrumentations are
// installed before express/pg are pulled in.
import '@asynccheck/shared/tracing';
import { startService, handleOnce, logger } from '@asynccheck/shared';
import { lockSnapshot, applyDecision } from './repository.js';
import { decide, SAGA_REPLY_KEYS } from './saga.js';
import { registerRoutes } from './routes.js';

const QUEUE = 'order.saga';
const CONSUMER = 'order-service';

await startService({
  name: 'order-service',
  migrationsDir: new URL('../migrations', import.meta.url).pathname,
  setup: ({ pool, relay }) => ({
    consumers: [
      {
        queue: QUEUE,
        bindings: SAGA_REPLY_KEYS,
        handler: async (event) => {
          const outcome = await handleOnce(pool, { consumer: CONSUMER, event, queue: QUEUE }, async (client) => {
            const snapshot = await lockSnapshot(client, event.correlationId);
            if (!snapshot) {
              // The reply beat its own order's commit (or the order is gone).
              // Throwing routes the message through the delay queue and it is
              // retried a few seconds later.
              throw new Error(`order ${event.correlationId} not found`);
            }

            const decision = decide(snapshot, event);
            if (!decision) {
              logger.info('saga no-op', {
                order_id: event.correlationId, type: event.type, status: snapshot.status,
              });
              return { applied: false };
            }

            await applyDecision(client, { snapshot, decision, causedBy: event });
            logger.info('saga advanced', {
              order_id: event.correlationId,
              type: event.type,
              from: snapshot.status,
              to: decision.status,
              emitted: (decision.emit ?? []).map((c) => c.type),
            });
            return { applied: true };
          });

          if (outcome.status === 'processed') await relay.drain().catch(() => {});
        },
      },
    ],
    routes: registerRoutes,
  }),
});
