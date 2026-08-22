/**
 * One topic exchange carries the whole choreography; three helper exchanges
 * implement retry-with-backoff and a parking lot, entirely inside the broker.
 *
 *   orders.events            (topic)  every command/event is published here
 *   orders.retry             (direct) a failed message is republished here...
 *   <queue>.retry.<delay>ms           ...where it waits out the tier's TTL...
 *   orders.requeue           (direct) ...then dead-letters back onto the queue.
 *   orders.parking           (direct) after maxAttempts it is parked here.
 *
 * Nothing sleeps in application code: the delay is the broker's message TTL, so
 * a consumer restart does not lose in-flight retries.
 *
 * Why a queue per delay tier rather than one retry queue?
 *   - Backoff is exponential (1s, 2s, 4s, ...), and a per-queue TTL can only
 *     express one delay.
 *   - Per-*message* TTL in a shared queue would suffer head-of-line blocking:
 *     RabbitMQ only expires messages at the head, so one 30s message stalls the
 *     1s messages queued behind it.
 *   - Queue arguments are immutable, so the delay is in the queue name. Tuning
 *     AMQP_RETRY_DELAY_MS declares new tiers instead of failing to redeclare
 *     existing ones with different arguments.
 */
export const EXCHANGES = Object.freeze({
  events: 'orders.events',
  retry: 'orders.retry',
  requeue: 'orders.requeue',
  parking: 'orders.parking',
});

export const MAX_BACKOFF_MS = 60_000;

/** Delay before attempt n+1, capped so a long outage does not park everything. */
export function backoffFor(attempt, baseMs) {
  return Math.min(baseMs * 2 ** Math.max(attempt - 1, 0), MAX_BACKOFF_MS);
}

/** The distinct delay tiers a queue needs for `maxAttempts` tries. */
export function delayTiers(baseMs, maxAttempts) {
  const tiers = new Set();
  for (let attempt = 1; attempt < Math.max(maxAttempts, 1); attempt += 1) {
    tiers.add(backoffFor(attempt, baseMs));
  }
  return [...tiers].sort((a, b) => a - b);
}

export const retryQueueName = (queue, delayMs) => `${queue}.retry.${delayMs}ms`;
export const retryRoutingKey = (queue, delayMs) => `${queue}.${delayMs}`;

export async function assertExchanges(channel) {
  await channel.assertExchange(EXCHANGES.events, 'topic', { durable: true });
  await channel.assertExchange(EXCHANGES.retry, 'direct', { durable: true });
  await channel.assertExchange(EXCHANGES.requeue, 'direct', { durable: true });
  await channel.assertExchange(EXCHANGES.parking, 'direct', { durable: true });
}

/**
 * Declares a consumer queue plus its delay tiers and parking lot.
 * @param {string}   queue     e.g. "inventory.commands"
 * @param {string[]} bindings  routing keys on orders.events
 */
export async function assertConsumerQueue(channel, queue, bindings, { retryDelayMs, maxAttempts }) {
  // The live queue carries no arguments at all, so its declaration never
  // conflicts when retry policy is retuned.
  await channel.assertQueue(queue, { durable: true });
  await channel.assertQueue(`${queue}.parking`, { durable: true });

  for (const delay of delayTiers(retryDelayMs, maxAttempts)) {
    const name = retryQueueName(queue, delay);
    await channel.assertQueue(name, {
      durable: true,
      arguments: {
        'x-message-ttl': delay,
        'x-dead-letter-exchange': EXCHANGES.requeue,
        'x-dead-letter-routing-key': queue,
      },
    });
    await channel.bindQueue(name, EXCHANGES.retry, retryRoutingKey(queue, delay));
  }

  for (const key of bindings) {
    await channel.bindQueue(queue, EXCHANGES.events, key);
  }
  await channel.bindQueue(queue, EXCHANGES.requeue, queue);
  await channel.bindQueue(`${queue}.parking`, EXCHANGES.parking, queue);
}

/**
 * How many times this message has already been tried. The counter is an explicit
 * header rather than RabbitMQ's x-death, because a retried message is published
 * (not rejected) and so carries no death record for its own queue.
 */
export function deliveryAttempt(msg) {
  const raw = msg?.properties?.headers?.['x-attempts'];
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n + 1 : 1;
}
