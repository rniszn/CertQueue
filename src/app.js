import express from 'express';
import { checkDbHealth } from './db/pool.js';
import { checkRedisHealth } from './queue/redis.js';

/**
 * Creates the Express application.
 * Public routes (like /health) are registered before future auth middleware.
 */
export function createApp({ pool, redis }) {
  const app = express();
  app.use(express.json());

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

  // Protected API, UI, and bull-board routes will be mounted below Basic Auth middleware in M2–M7.

  return app;
}
