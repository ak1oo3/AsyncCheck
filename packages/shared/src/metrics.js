import client from 'prom-client';
import { config } from './config.js';

export const registry = new client.Registry();
registry.setDefaultLabels({ service: config.serviceName });
client.collectDefaultMetrics({ register: registry });

const counter = (name, help, labelNames = []) =>
  new client.Counter({ name, help, labelNames, registers: [registry] });

export const metrics = {
  eventsPublished: counter('events_published_total', 'Messages published to the bus', ['type']),
  eventsConsumed: counter('events_consumed_total', 'Messages consumed', ['queue', 'type', 'outcome']),
  duplicatesDropped: counter(
    'events_duplicate_dropped_total',
    'Redelivered messages skipped by the idempotency guard',
    ['queue', 'type'],
  ),
  eventsRetried: counter('events_retried_total', 'Messages sent to the delay queue', ['queue', 'type']),
  eventsParked: counter('events_parked_total', 'Messages parked in the dead-letter queue', ['queue', 'type']),
  outboxPublished: counter('outbox_records_published_total', 'Outbox records relayed to the broker'),
  sagaCompleted: counter('saga_completed_total', 'Sagas reaching a terminal state', ['outcome']),
  compensations: counter('saga_compensations_total', 'Compensating transactions issued', ['step']),

  processingDuration: new client.Histogram({
    name: 'event_processing_duration_seconds',
    help: 'Handler wall time per message',
    labelNames: ['queue', 'type'],
    buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
    registers: [registry],
  }),
  sagaDuration: new client.Histogram({
    name: 'saga_duration_seconds',
    help: 'Order creation to terminal saga state',
    labelNames: ['outcome'],
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30],
    registers: [registry],
  }),
  outboxLag: new client.Gauge({
    name: 'outbox_pending_records',
    help: 'Outbox records committed but not yet published',
    registers: [registry],
  }),
};
