import { config } from './config.js';
import { logger } from './logger.js';
import { createPool, migrate } from './db.js';
import { createBroker } from './broker.js';
import { startRelay } from './outbox.js';
import { createApp } from './http.js';

/**
 * Boots a service: database + migrations, broker connection, outbox relay,
 * consumers, HTTP surface (health/ready/metrics + domain routes), and an
 * orderly shutdown that stops taking work before it drops connections.
 *
 * `setup(deps)` returns { consumers: [{ queue, bindings, handler }], routes }.
 */
export async function startService({ name, migrationsDir, setup }) {
  logger.info('starting service', { service: name, env: config.env });

  const pool = await createPool();
  await migrate(pool, migrationsDir);
  const broker = await createBroker({ serviceName: name });
  const relay = startRelay({ pool, broker });

  const deps = { pool, broker, relay, config, logger };
  const { consumers = [], routes } = (await setup(deps)) ?? {};

  for (const consumer of consumers) {
    await broker.consume(consumer);
  }

  const app = createApp({
    routes: routes ? (a) => routes(a, deps) : undefined,
    readiness: async () => {
      await pool.query('SELECT 1');
      return broker.healthy;
    },
  });

  const server = app.listen(config.port, () =>
    logger.info('http listening', { port: config.port }),
  );

  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('shutting down', { signal });
    server.close();
    relay.stop();
    await relay.drain().catch(() => {});
    await broker.close();
    await pool.end().catch(() => {});
    setTimeout(() => process.exit(0), 250).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('unhandledRejection', (err) => logger.error('unhandledRejection', { err }));

  return { ...deps, app, server, shutdown };
}
