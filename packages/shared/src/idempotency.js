import { withTransaction } from './db.js';
import { logger } from './logger.js';
import { metrics } from './metrics.js';
import { trace } from '@opentelemetry/api';

/**
 * Claim an envelope for a consumer. Returns false when this (event_id, consumer)
 * pair has been seen before.
 *
 * The claim is an INSERT inside the *same transaction* as the business write, so
 * "we recorded that we handled it" and "we handled it" either both commit or
 * both roll back. That is what turns RabbitMQ's at-least-once delivery into
 * effectively-once processing without any distributed-transaction machinery.
 */
export async function claim(client, { eventId, consumer, eventType, correlationId }) {
  const { rowCount } = await client.query(
    `INSERT INTO processed_events (event_id, consumer, event_type, correlation_id)
     VALUES ($1, $2, $3, $4)
     ON CONFLICT (event_id, consumer) DO NOTHING`,
    [eventId, consumer, eventType, correlationId ?? null],
  );
  return rowCount === 1;
}

/**
 * Run `fn(client)` exactly once per (event, consumer). Duplicates are dropped
 * and acked -- redelivery is normal, not an error.
 */
export async function handleOnce(pool, { consumer, event, queue }, fn) {
  return withTransaction(pool, async (client) => {
    const fresh = await claim(client, {
      eventId: event.id,
      consumer,
      eventType: event.type,
      correlationId: event.correlationId,
    });

    if (!fresh) {
      metrics.duplicatesDropped.inc({ queue: queue ?? consumer, type: event.type });
      trace.getActiveSpan()?.setAttribute('app.duplicate', true);
      logger.info('duplicate dropped', {
        consumer, event_id: event.id, type: event.type, correlation_id: event.correlationId,
      });
      return { status: 'duplicate' };
    }

    const result = await fn(client);
    return { status: 'processed', result };
  });
}
