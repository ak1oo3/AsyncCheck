import { propagation, context } from '@opentelemetry/api';
import { config } from './config.js';
import { logger } from './logger.js';
import { metrics } from './metrics.js';
import { withTransaction } from './db.js';
import { assertEvent } from './events.js';

/**
 * Transactional outbox.
 *
 * A consumer that writes to its database and then publishes has a dual-write
 * problem: crash in between and the state change exists with no message, which
 * strands the saga forever. Instead the outgoing message is INSERTed in the same
 * transaction as the domain write, and a relay publishes it afterwards. Crash
 * anywhere and the relay simply publishes on restart. Worst case the same
 * message is published twice -- which is exactly what the consumers' idempotency
 * ledger is there for.
 */
export async function enqueue(client, event, { routingKey } = {}) {
  assertEvent(event);
  const traceContext = {};
  propagation.inject(context.active(), traceContext);
  await client.query(
    `INSERT INTO outbox (event_id, event_type, routing_key, correlation_id, payload, trace_context)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (event_id) DO NOTHING`,
    [
      event.id,
      event.type,
      routingKey ?? event.type,
      event.correlationId,
      JSON.stringify(event),
      JSON.stringify(traceContext),
    ],
  );
  return event;
}

export function startRelay({ pool, broker, intervalMs = config.outbox.pollIntervalMs }) {
  let stopped = false;
  let timer = null;
  let draining = false;
  let dirty = false;

  async function drain({ measureLag = false } = {}) {
    if (stopped || draining) {
      // A drain requested while one is in flight is not dropped: the running
      // pass loops again so the newly committed record is not left waiting for
      // the next poll tick.
      dirty = dirty || !stopped;
      return;
    }
    draining = true;
    try {
      let published = 0;
      // FOR UPDATE SKIP LOCKED keeps this safe if a second replica is running;
      // ORDER BY id preserves publish order for a single relay instance.
      for (;;) {
        const batch = await withTransaction(pool, async (client) => {
          const { rows } = await client.query(
            `SELECT id, routing_key, payload, trace_context
               FROM outbox
              WHERE published_at IS NULL
              ORDER BY id
              LIMIT $1
              FOR UPDATE SKIP LOCKED`,
            [config.outbox.batchSize],
          );
          if (rows.length === 0) return 0;

          for (const row of rows) {
            const parentCtx = propagation.extract(context.active(), row.trace_context ?? {});
            await context.with(parentCtx, () =>
              broker.publish(row.payload, { routingKey: row.routing_key, awaitConfirm: false }),
            );
          }
          // One confirm round trip for the whole batch, before anything is
          // marked published: the broker owns every message in `rows` by here.
          await broker.flush();
          await client.query(
            'UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])',
            [rows.map((r) => r.id)],
          );
          return rows.length;
        });
        if (!batch) break;
        published += batch;
        metrics.outboxPublished.inc(batch);
        if (batch < config.outbox.batchSize) break;
      }
      if (published) logger.debug('outbox drained', { published });

      if (measureLag) {
        const { rows } = await pool.query('SELECT count(*)::int AS n FROM outbox WHERE published_at IS NULL');
        metrics.outboxLag.set(rows[0].n);
      }
    } catch (err) {
      logger.error('outbox relay error', { err });
    } finally {
      draining = false;
    }
    if (dirty) {
      dirty = false;
      await drain();
    }
  }

  timer = setInterval(() => drain({ measureLag: true }), intervalMs);
  timer.unref?.();
  drain();

  return {
    drain,
    stop() {
      stopped = true;
      if (timer) clearInterval(timer);
    },
  };
}
