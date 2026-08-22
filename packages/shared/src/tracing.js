/**
 * Imported with `node --import` before any application code so that the
 * instrumentations can monkey-patch http/express/pg on require.
 *
 * amqplib auto-instrumentation is deliberately NOT used. Message-driven spans
 * are created by hand in broker.js so that a consumer span is a *child* of the
 * publishing span across the queue boundary (via a traceparent header carried
 * on the message), which is what makes one order render as a single Jaeger
 * trace spanning all five services.
 */
import { NodeSDK } from '@opentelemetry/sdk-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { Resource } from '@opentelemetry/resources';
import {
  SEMRESATTRS_SERVICE_NAME,
  SEMRESATTRS_SERVICE_VERSION,
  SEMRESATTRS_DEPLOYMENT_ENVIRONMENT,
} from '@opentelemetry/semantic-conventions';
import { HttpInstrumentation } from '@opentelemetry/instrumentation-http';
import { ExpressInstrumentation } from '@opentelemetry/instrumentation-express';
import { PgInstrumentation } from '@opentelemetry/instrumentation-pg';
import { config } from './config.js';

let sdk = null;

if (config.tracing.enabled) {
  sdk = new NodeSDK({
    resource: new Resource({
      [SEMRESATTRS_SERVICE_NAME]: config.serviceName,
      [SEMRESATTRS_SERVICE_VERSION]: process.env.SERVICE_VERSION ?? '1.0.0',
      [SEMRESATTRS_DEPLOYMENT_ENVIRONMENT]: config.env,
    }),
    traceExporter: new OTLPTraceExporter({
      url: `${config.tracing.endpoint}/v1/traces`,
    }),
    instrumentations: [
      new HttpInstrumentation({
        // Health and metrics scrapes would otherwise drown the trace list.
        ignoreIncomingRequestHook: (req) =>
          ['/healthz', '/readyz', '/metrics'].includes((req.url ?? '').split('?')[0]),
      }),
      new ExpressInstrumentation(),
      new PgInstrumentation({ enhancedDatabaseReporting: true }),
    ],
  });

  sdk.start();

  const shutdown = () => {
    sdk.shutdown().catch(() => {}).finally(() => process.exit(0));
  };
  process.once('SIGTERM', shutdown);
  process.once('SIGINT', shutdown);
}

export { sdk };
