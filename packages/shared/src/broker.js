import amqp from 'amqplib';
import { context, propagation, trace, SpanKind, SpanStatusCode } from '@opentelemetry/api';
import { config } from './config.js';
import { logger } from './logger.js';
import { metrics } from './metrics.js';
import {
  EXCHANGES,
  assertExchanges,
  assertConsumerQueue,
  deliveryAttempt,
  backoffFor,
  retryRoutingKey,
} from './topology.js';
import { assertEvent } from './events.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function connectWithRetry(url, attempts) {
  let lastErr;
  for (let i = 1; i <= attempts; i += 1) {
    try {
      return await amqp.connect(url);
    } catch (err) {
      lastErr = err;
      const wait = Math.min(1000 * i, 5000);
      logger.warn('amqp connect failed, retrying', { attempt: i, wait_ms: wait, err: err.message });
      await sleep(wait);
    }
  }
  throw lastErr;
}

export async function createBroker({ serviceName = config.serviceName } = {}) {
  const connection = await connectWithRetry(config.amqp.url, config.amqp.connectRetries);
  connection.on('error', (err) => logger.error('amqp connection error', { err }));
  connection.on('close', () => logger.warn('amqp connection closed'));

  // Publishing uses a confirm channel: the outbox relay must not mark a record
  // as published until the broker has actually taken responsibility for it.
  const pubChannel = await connection.createConfirmChannel();
  const subChannel = await connection.createChannel();
  await subChannel.prefetch(config.amqp.prefetch);
  await assertExchanges(pubChannel);

  let closing = false;

  function publishConfirmed(exchange, routingKey, buffer, options) {
    return new Promise((resolve, reject) => {
      pubChannel.publish(exchange, routingKey, buffer, options, (err) =>
        err ? reject(err) : resolve(),
      );
    });
  }

  /**
   * Publish one envelope. Trace context rides along in the message headers.
   *
   * `awaitConfirm: false` publishes without waiting for the broker's individual
   * ack -- the caller must then call flush() before it treats the batch as
   * durable. Confirming a batch in one round trip instead of one fsync-bound
   * round trip per message is what keeps the outbox relay from becoming the
   * pipeline's bottleneck.
   */
  async function publish(event, { routingKey, awaitConfirm = true } = {}) {
    assertEvent(event);
    const key = routingKey ?? event.type;
    const tracer = trace.getTracer(serviceName);
    const span = tracer.startSpan(`${key} publish`, {
      kind: SpanKind.PRODUCER,
      attributes: {
        'messaging.system': 'rabbitmq',
        'messaging.destination.name': EXCHANGES.events,
        'messaging.rabbitmq.destination.routing_key': key,
        'messaging.message.id': event.id,
        'app.correlation_id': event.correlationId,
      },
    });

    const headers = { 'x-event-type': event.type, 'x-correlation-id': event.correlationId };
    propagation.inject(trace.setSpan(context.active(), span), headers);

    try {
      const body = Buffer.from(JSON.stringify(event));
      const options = {
        persistent: true,
        contentType: 'application/json',
        messageId: event.id,
        correlationId: event.correlationId,
        type: event.type,
        timestamp: Date.now(),
        headers,
      };
      if (awaitConfirm) {
        await publishConfirmed(EXCHANGES.events, key, body, options);
      } else {
        pubChannel.publish(EXCHANGES.events, key, body, options);
      }

      // Chaos knob: re-publish the identical envelope (same event id) to prove
      // the consumers' idempotency guard drops the second copy.
      if (config.chaos.duplicatePublishRate > 0 && Math.random() < config.chaos.duplicatePublishRate) {
        if (awaitConfirm) await publishConfirmed(EXCHANGES.events, key, body, options);
        else pubChannel.publish(EXCHANGES.events, key, body, options);
        logger.debug('chaos: duplicate publish', { event_id: event.id, type: event.type });
      }

      metrics.eventsPublished.inc({ type: event.type });
      logger.info('published', {
        event_id: event.id,
        type: event.type,
        correlation_id: event.correlationId,
      });
    } catch (err) {
      span.recordException(err);
      span.setStatus({ code: SpanStatusCode.ERROR, message: err.message });
      throw err;
    } finally {
      span.end();
    }
  }

  /**
   * Subscribe to a queue. The handler is invoked inside a CONSUMER span whose
   * parent is the publisher's span, so one order is one Jaeger trace.
   *
   * Failure policy: throw -> nack(requeue=false) -> broker parks the message in
   * <queue>.retry for retryDelayMs -> redelivered. After maxAttempts the
   * message is moved to <queue>.parking and acked so the queue keeps draining.
   */
  async function consume({ queue, bindings = [], handler }) {
    await assertConsumerQueue(subChannel, queue, bindings, {
      retryDelayMs: config.amqp.retryDelayMs,
      maxAttempts: config.amqp.maxAttempts,
    });
    const tracer = trace.getTracer(serviceName);

    await subChannel.consume(queue, async (msg) => {
      if (!msg) return;
      const attempt = deliveryAttempt(msg);
      let event;
      try {
        event = assertEvent(JSON.parse(msg.content.toString()));
      } catch (err) {
        // Unparseable message: retrying cannot help, park it immediately.
        logger.error('malformed message parked', { queue, err });
        metrics.eventsParked.inc({ queue, type: 'unknown' });
        await publishConfirmed(EXCHANGES.parking, queue, msg.content, { persistent: true });
        subChannel.ack(msg);
        return;
      }

      const parentCtx = propagation.extract(context.active(), msg.properties.headers ?? {});
      const span = tracer.startSpan(
        `${queue} process`,
        {
          kind: SpanKind.CONSUMER,
          attributes: {
            'messaging.system': 'rabbitmq',
            'messaging.operation': 'process',
            'messaging.source.name': queue,
            'messaging.message.id': event.id,
            'messaging.rabbitmq.delivery_attempt': attempt,
            'app.event_type': event.type,
            'app.correlation_id': event.correlationId,
          },
        },
        parentCtx,
      );

      const stop = metrics.processingDuration.startTimer({ queue, type: event.type });
      try {
        await context.with(trace.setSpan(parentCtx, span), async () => {
          if (
            config.chaos.handlerFailureRate > 0 &&
            Math.random() < config.chaos.handlerFailureRate
          ) {
            throw new Error('chaos: injected handler failure');
          }
          await handler(event, { attempt, queue, raw: msg });
        });
        stop();
        metrics.eventsConsumed.inc({ queue, type: event.type, outcome: 'ok' });
        subChannel.ack(msg);
      } catch (err) {
        stop();
        span.recordException(err);
        span.setStatus({ code: SpanStatusCode.ERROR, message: err.message });
        metrics.eventsConsumed.inc({ queue, type: event.type, outcome: 'error' });

        // Republish-then-ack rather than nack: it lets the message choose its
        // backoff tier and carry its own attempt counter. If the process dies
        // between the two, the original is redelivered and the idempotency
        // ledger absorbs the duplicate.
        const headers = { ...(msg.properties.headers ?? {}), 'x-attempts': attempt };

        if (attempt >= config.amqp.maxAttempts) {
          logger.error('parking message after exhausting retries', {
            queue, event_id: event.id, type: event.type, attempt, err,
          });
          metrics.eventsParked.inc({ queue, type: event.type });
          await publishConfirmed(EXCHANGES.parking, queue, msg.content, {
            persistent: true,
            headers: { ...headers, 'x-parked-reason': err.message, 'x-parked-at': new Date().toISOString() },
          });
        } else {
          const delay = backoffFor(attempt, config.amqp.retryDelayMs);
          logger.warn('handler failed, scheduling retry', {
            queue, event_id: event.id, type: event.type, attempt, retry_in_ms: delay, err: err.message,
          });
          metrics.eventsRetried.inc({ queue, type: event.type });
          await publishConfirmed(EXCHANGES.retry, retryRoutingKey(queue, delay), msg.content, {
            persistent: true,
            contentType: 'application/json',
            messageId: event.id,
            headers: { ...headers, 'x-last-error': err.message },
          });
        }
        subChannel.ack(msg);
      } finally {
        span.end();
      }
    });

    logger.info('consuming', { queue, bindings });
  }

  async function close() {
    if (closing) return;
    closing = true;
    try {
      await subChannel.close();
      await pubChannel.close();
      await connection.close();
    } catch (err) {
      logger.warn('error closing amqp', { err: err.message });
    }
  }

  return {
    publish,
    /** Block until the broker has acknowledged every message published so far. */
    flush: () => pubChannel.waitForConfirms(),
    consume,
    close,
    get healthy() {
      return !closing && Boolean(connection.connection?.stream?.readable);
    },
    connection,
  };
}
