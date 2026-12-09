import express from 'express';
import multer from 'multer';
import { checkDbHealth } from './db/pool.js';
import { checkRedisHealth } from './queue/redis.js';
import { createEventsRouter } from './routes/events.js';
import { CsvValidationError } from './services/csvValidator.js';

/**
 * Creates the Express application with injected dependencies.
 * Public routes (like /health) are registered before future auth middleware.
 */
export function createApp({ pool, redis, producer = null }) {
  const app = express();
  app.use(express.json({ limit: '10kb' }));

  // Public health check (no auth required)
  app.get('/health', async (_req, res) => {
    const [dbResult, redisResult] = await Promise.allSettled([
      checkDbHealth(pool),
      checkRedisHealth(redis),
    ]);

    const postgresUp = dbResult.status === 'fulfilled';
    const redisUp = redisResult.status === 'fulfilled';
    const healthy = postgresUp && redisUp;

    res.status(healthy ? 200 : 503).json({
      status: healthy ? 'ok' : 'degraded',
      postgres: postgresUp ? 'up' : `down: ${dbResult.reason?.message || 'error'}`,
      redis: redisUp ? 'up' : `down: ${redisResult.reason?.message || 'error'}`,
    });
  });

  // Protected routes (Basic Auth middleware will be mounted above this in M7)
  app.use('/events', createEventsRouter({ pool, producer }));

  // JSON 404 handler for unknown routes
  app.use((_req, res) => {
    res.status(404).json({ error: 'Not found' });
  });

  // JSON error handler for Multer, CSV validation, body-parser, and unexpected errors
  app.use((err, _req, res, _next) => {
    if (err instanceof multer.MulterError) {
      const status = err.code === 'LIMIT_FILE_SIZE' ? 413 : 400;
      const message =
        err.code === 'LIMIT_FILE_SIZE'
          ? 'Uploaded file exceeds the 2 MB limit'
          : err.message;
      return res.status(status).json({ error: message });
    }

    if (err instanceof CsvValidationError) {
      return res.status(err.status).json({ error: err.message });
    }

    if (err?.type === 'entity.too.large') {
      return res.status(413).json({ error: 'Request body exceeds 10kb limit' });
    }

    if (err?.type === 'entity.parse.failed') {
      return res.status(400).json({ error: 'Invalid JSON request body' });
    }

    console.error('Unhandled API error:', err);
    return res.status(500).json({ error: 'Internal server error' });
  });

  return app;
}
