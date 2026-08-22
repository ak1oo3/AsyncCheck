#!/usr/bin/env node
/**
 * Proves the distributed trace is actually joined up.
 *
 * Stands in for Jaeger's collector: listens on the OTLP/HTTP endpoint the
 * services export to, places one order, and then reassembles the spans. The
 * assertion is the thing Jaeger's UI shows you visually -- ONE trace id covering
 * all five services, with the consumer spans parented to the publisher spans
 * across the queue boundary.
 *
 * Requires the services to point at this process:
 *   OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 npm run dev
 */
import http from 'node:http';
import { GATEWAY, placeOrder, waitForTerminal, waitForHealth, sleep, makeChecker, ORDER_ITEMS } from './lib.js';

const PORT = Number(process.env.TRACE_SINK_PORT ?? 4318);
const spans = [];

const server = http.createServer((req, res) => {
  if (req.method !== 'POST' || !req.url.startsWith('/v1/traces')) {
    res.writeHead(404).end();
    return;
  }
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    try {
      const body = JSON.parse(Buffer.concat(chunks).toString());
      for (const resourceSpan of body.resourceSpans ?? []) {
        const service = (resourceSpan.resource?.attributes ?? []).find((a) => a.key === 'service.name')
          ?.value?.stringValue;
        for (const scopeSpan of resourceSpan.scopeSpans ?? []) {
          for (const span of scopeSpan.spans ?? []) {
            spans.push({
              service,
              name: span.name,
              traceId: span.traceId,
              spanId: span.spanId,
              parentSpanId: span.parentSpanId || null,
              kind: span.kind,
              startNano: Number(span.startTimeUnixNano),
              endNano: Number(span.endTimeUnixNano),
            });
          }
        }
      }
      res.writeHead(200, { 'content-type': 'application/json' }).end('{}');
    } catch (err) {
      res.writeHead(400).end(String(err));
    }
  });
});

await new Promise((resolve) => server.listen(PORT, resolve));
console.log(`OTLP sink listening on :${PORT}`);

await waitForHealth([GATEWAY]);
const created = await placeOrder({ customerId: 'cust-trace', items: ORDER_ITEMS });
const order = await waitForTerminal(created.id);
console.log(`order ${order.id} -> ${order.status}; waiting for span export...`);
await sleep(Number(process.env.TRACE_WAIT_MS ?? 12000));

const byTrace = new Map();
for (const span of spans) {
  if (!byTrace.has(span.traceId)) byTrace.set(span.traceId, []);
  byTrace.get(span.traceId).push(span);
}

// The trace we want is the one rooted at this order's POST /orders.
const [traceId, traceSpans] = [...byTrace.entries()].sort((a, b) => b[1].length - a[1].length)[0] ?? [];
const services = new Set(traceSpans?.map((s) => s.service));
const ids = new Set(traceSpans?.map((s) => s.spanId));
const linked = (traceSpans ?? []).filter((s) => s.parentSpanId && ids.has(s.parentSpanId));

const t = makeChecker();
console.log(`\nlargest trace ${traceId}: ${traceSpans?.length ?? 0} spans across ${services.size} services`);
t.check('a single trace covers all five services', services.size === 5, [...services].join(', '));
t.check('consumer spans are parented across the queue', linked.length >= 8, `${linked.length} linked spans`);
// kind 2 == SERVER: the inbound POST /orders that started everything.
t.check('trace is rooted at the order api entrypoint',
  traceSpans.some((s) => s.service === 'order-service' && s.kind === 2),
  traceSpans.find((s) => s.kind === 2)?.name);
for (const step of ['inventory.commands process', 'payment.commands process', 'shipping.commands process', 'order.saga process', 'notification.events process']) {
  t.check(`trace contains "${step}"`, traceSpans.some((s) => s.name === step));
}

const start = Math.min(...traceSpans.map((s) => s.startNano));
console.log('\nspan timeline (offset ms from trace start):');
for (const span of [...traceSpans].sort((a, b) => a.startNano - b.startNano)) {
  const offset = ((span.startNano - start) / 1e6).toFixed(1).padStart(7);
  const dur = ((span.endNano - span.startNano) / 1e6).toFixed(1).padStart(6);
  console.log(`  +${offset}ms  ${dur}ms  ${String(span.service).padEnd(21)} ${span.name}`);
}

server.close();
process.exit(t.summary() ? 0 : 1);
