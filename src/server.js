import { loadConfig } from './config/env.js';
import { createPool, checkDbHealth } from './db/pool.js';
import { createRedisClient, checkRedisHealth } from './queue/redis.js';
import { createApp } from './app.js';

async function start() {
  const config = loadConfig();
  const pool = createPool(config.databaseUrl);
  const redis = createRedisClient(config.redisUrl);

  await checkDbHealth(pool);
  await checkRedisHealth(redis);

  const app = createApp({ pool, redis });
  const server = app.listen(config.port, () => {
    console.log(`CertQueue API listening on port ${config.port}`);
  });

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`Received ${signal}, shutting down gracefully...`);

    await new Promise((resolve) => server.close(resolve));
    await Promise.allSettled([pool.end(), redis.quit()]);
    process.exit(0);
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

start().catch((err) => {
  console.error('Failed to start CertQueue API:', err);
  process.exit(1);
});
