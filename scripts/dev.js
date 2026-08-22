#!/usr/bin/env node
/**
 * Runs all five services in one terminal without Docker, for when you already
 * have PostgreSQL and RabbitMQ available locally (see README "Running natively").
 * Docker Compose remains the supported path; this is a development convenience
 * and the only way to point the stack at the local trace sink used by
 * `npm run verify:tracing`.
 */
import { spawn } from 'node:child_process';

const PG_HOST = process.env.PGHOST ?? 'localhost';
const PG_PORT = process.env.PGPORT ?? '5432';
const AMQP_URL = process.env.AMQP_URL ?? 'amqp://asynccheck:asynccheck@localhost:5672';
const OTLP = process.env.OTEL_EXPORTER_OTLP_ENDPOINT ?? 'http://localhost:4318';

const SERVICES = [
  ['order-service', 3000, 'order'],
  ['inventory-service', 3001, 'inventory'],
  ['payment-service', 3002, 'payment'],
  ['shipping-service', 3003, 'shipping'],
  ['notification-service', 3004, 'notification'],
];

const COLORS = ['\x1b[36m', '\x1b[32m', '\x1b[33m', '\x1b[35m', '\x1b[34m'];
const RESET = '\x1b[0m';
const children = [];

SERVICES.forEach(([name, port, db], i) => {
  const child = spawn(process.execPath, [`services/${name}/src/index.js`], {
    env: {
      ...process.env,
      SERVICE_NAME: name,
      PORT: String(port),
      DATABASE_URL: `postgres://${db}_svc:${db}_svc@${PG_HOST}:${PG_PORT}/${db}_db`,
      AMQP_URL,
      OTEL_EXPORTER_OTLP_ENDPOINT: OTLP,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  children.push(child);

  const prefix = `${COLORS[i % COLORS.length]}${name.padEnd(21)}${RESET}|`;
  const pipe = (stream) => {
    let buffer = '';
    stream.on('data', (chunk) => {
      buffer += chunk.toString();
      const lines = buffer.split('\n');
      buffer = lines.pop() ?? '';
      for (const line of lines) if (line.trim()) console.log(`${prefix} ${line}`);
    });
  };
  pipe(child.stdout);
  pipe(child.stderr);
  child.on('exit', (code) => console.log(`${prefix} exited with ${code}`));
});

const stop = () => {
  for (const child of children) child.kill('SIGTERM');
  setTimeout(() => process.exit(0), 1500);
};
process.on('SIGINT', stop);
process.on('SIGTERM', stop);
