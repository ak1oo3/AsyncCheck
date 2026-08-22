import express from 'express';
import { config } from './config.js';
import { logger } from './logger.js';
import { registry } from './metrics.js';

export function createApp({ readiness = () => true, routes } = {}) {
  const app = express();
  app.use(express.json({ limit: '256kb' }));
  app.disable('x-powered-by');

  app.get('/healthz', (_req, res) => res.json({ ok: true, service: config.serviceName }));

  app.get('/readyz', async (_req, res) => {
    try {
      const ready = await readiness();
      res.status(ready ? 200 : 503).json({ ready: Boolean(ready), service: config.serviceName });
    } catch (err) {
      res.status(503).json({ ready: false, error: err.message });
    }
  });

  app.get('/metrics', async (_req, res) => {
    res.set('Content-Type', registry.contentType);
    res.end(await registry.metrics());
  });

  if (routes) routes(app);

  app.use((req, res) => res.status(404).json({ error: 'not_found', path: req.path }));

  // eslint-disable-next-line no-unused-vars
  app.use((err, req, res, _next) => {
    const status = err.status ?? 500;
    if (status >= 500) logger.error('unhandled http error', { err, path: req.path });
    res.status(status).json({ error: err.code ?? 'internal_error', message: err.message });
  });

  return app;
}

export class HttpError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}
