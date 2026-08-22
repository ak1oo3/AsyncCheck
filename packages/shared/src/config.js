const bool = (v, dflt) => (v === undefined ? dflt : /^(1|true|yes|on)$/i.test(String(v)));
const num = (v, dflt) => (v === undefined || v === '' ? dflt : Number(v));

/**
 * Every knob the platform exposes lives here so a service never reads
 * process.env directly. Defaults are the docker-compose values.
 */
export const config = {
  serviceName: process.env.SERVICE_NAME ?? 'unknown-service',
  env: process.env.NODE_ENV ?? 'development',
  port: num(process.env.PORT, 3000),
  logLevel: process.env.LOG_LEVEL ?? 'info',

  amqp: {
    url: process.env.AMQP_URL ?? 'amqp://guest:guest@rabbitmq:5672',
    prefetch: num(process.env.AMQP_PREFETCH, 16),
    // How many times a message is retried through the delay queue before it is
    // parked in the dead-letter queue for a human to look at.
    maxAttempts: num(process.env.AMQP_MAX_ATTEMPTS, 5),
    retryDelayMs: num(process.env.AMQP_RETRY_DELAY_MS, 5000),
    connectRetries: num(process.env.AMQP_CONNECT_RETRIES, 30),
  },

  db: {
    url: process.env.DATABASE_URL ?? '',
    poolMax: num(process.env.DB_POOL_MAX, 10),
    connectRetries: num(process.env.DB_CONNECT_RETRIES, 30),
  },

  outbox: {
    pollIntervalMs: num(process.env.OUTBOX_POLL_INTERVAL_MS, 200),
    batchSize: num(process.env.OUTBOX_BATCH_SIZE, 100),
  },

  tracing: {
    enabled: bool(process.env.OTEL_ENABLED, true),
    endpoint: process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? 'http://jaeger:4318',
  },

  chaos: {
    // Publish every outbox record twice. Proves consumers are idempotent:
    // the duplicate is detected and dropped, order state never double-applies.
    duplicatePublishRate: num(process.env.CHAOS_DUPLICATE_PUBLISH_RATE, 0),
    // Fraction of handler invocations that throw before doing any work,
    // exercising the retry -> delay-queue -> redelivery path.
    handlerFailureRate: num(process.env.CHAOS_HANDLER_FAILURE_RATE, 0),
  },
};

export { bool as parseBool, num as parseNum };
