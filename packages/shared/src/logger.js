import { trace } from '@opentelemetry/api';
import { config } from './config.js';

const LEVELS = { debug: 10, info: 20, warn: 30, error: 40 };
const threshold = LEVELS[config.logLevel] ?? LEVELS.info;

function emit(level, msg, fields = {}) {
  if (LEVELS[level] < threshold) return;
  const span = trace.getActiveSpan();
  const ctx = span?.spanContext();
  const line = {
    ts: new Date().toISOString(),
    level,
    service: config.serviceName,
    msg,
    ...fields,
  };
  // Correlating a log line with a Jaeger trace is the whole point of putting
  // trace_id on every line: paste it into Jaeger's search box, get the chain.
  if (ctx?.traceId) {
    line.trace_id = ctx.traceId;
    line.span_id = ctx.spanId;
  }
  if (line.err instanceof Error) {
    line.err = { message: line.err.message, stack: line.err.stack, name: line.err.name };
  }
  process.stdout.write(JSON.stringify(line) + '\n');
}

export const logger = {
  debug: (msg, fields) => emit('debug', msg, fields),
  info: (msg, fields) => emit('info', msg, fields),
  warn: (msg, fields) => emit('warn', msg, fields),
  error: (msg, fields) => emit('error', msg, fields),
};
