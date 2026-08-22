import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import pg from 'pg';
import { config } from './config.js';
import { logger } from './logger.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Tables every service owns, regardless of domain:
 *   processed_events - the idempotency ledger (at-least-once -> effectively-once)
 *   outbox           - domain writes and outgoing messages commit atomically
 */
export const PLATFORM_MIGRATION = `
CREATE TABLE IF NOT EXISTS processed_events (
  event_id       UUID        NOT NULL,
  consumer       TEXT        NOT NULL,
  event_type     TEXT        NOT NULL,
  correlation_id TEXT,
  processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (event_id, consumer)
);
CREATE INDEX IF NOT EXISTS processed_events_processed_at_idx ON processed_events (processed_at);

CREATE TABLE IF NOT EXISTS outbox (
  id             BIGSERIAL PRIMARY KEY,
  event_id       UUID        NOT NULL UNIQUE,
  event_type     TEXT        NOT NULL,
  routing_key    TEXT        NOT NULL,
  correlation_id TEXT        NOT NULL,
  payload        JSONB       NOT NULL,
  trace_context  JSONB,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
`;

export async function createPool() {
  if (!config.db.url) throw new Error('DATABASE_URL is not set');
  const pool = new pg.Pool({ connectionString: config.db.url, max: config.db.poolMax });
  pool.on('error', (err) => logger.error('pg pool error', { err }));

  let lastErr;
  for (let i = 1; i <= config.db.connectRetries; i += 1) {
    try {
      const client = await pool.connect();
      client.release();
      return pool;
    } catch (err) {
      lastErr = err;
      const wait = Math.min(500 * i, 5000);
      logger.warn('pg connect failed, retrying', { attempt: i, wait_ms: wait, err: err.message });
      await sleep(wait);
    }
  }
  throw lastErr;
}

export async function withTransaction(pool, fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

/** Dead-simple forward-only migrations: *.sql applied in filename order, once. */
export async function migrate(pool, dir) {
  await pool.query(
    'CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())',
  );

  const steps = [{ name: '000_platform', sql: PLATFORM_MIGRATION }];
  if (dir) {
    const files = (await readdir(dir)).filter((f) => f.endsWith('.sql')).sort();
    for (const file of files) {
      steps.push({ name: file, sql: await readFile(path.join(dir, file), 'utf8') });
    }
  }

  for (const step of steps) {
    const { rowCount } = await pool.query('SELECT 1 FROM schema_migrations WHERE name = $1', [step.name]);
    if (rowCount) continue;
    await withTransaction(pool, async (client) => {
      await client.query(step.sql);
      await client.query('INSERT INTO schema_migrations (name) VALUES ($1)', [step.name]);
    });
    logger.info('migration applied', { migration: step.name });
  }
}
