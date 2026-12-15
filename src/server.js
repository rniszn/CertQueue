import { loadConfig } from './config/env.js';
import { createPool, checkDbHealth } from './db/pool.js';
import { createRedisClient, checkRedisHealth } from './queue/redis.js';
import { createProducer } from './queue/producer.js';
import { createApp } from './app.js';
import {
  ensureWritableStorageDir,
  registerProcessHandlers,
} from './utils/processHandlers.js';

registerProcessHandlers();

async function start() {
  const config = loadConfig();
  ensureWritableStorageDir(config.storageDir);
  const pool = createPool(config.databaseUrl);
  const redis = createRedisClient(config.redisUrl);
  const producer = createProducer({
    pool,
    redisUrl: config.redisUrl,
    prefix: config.queuePrefix,
  });

  await checkDbHealth(pool);
  await checkRedisHealth(redis);

  if (!config.basicAuthUser || !config.basicAuthPass) {
    throw new Error('BASIC_AUTH_USER and BASIC_AUTH_PASS must be set');
  }

  const app = createApp({
    pool,
    redis,
    producer,
    auth: { user: config.basicAuthUser, pass: config.basicAuthPass },
    storageDir: config.storageDir,
    trustProxy: config.trustProxy,
  });
  const server = app.listen(config.port, () => {
    console.log(`CertQueue API listening on port ${config.port}`);
  });

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`Received ${signal}, shutting down gracefully...`);

    await new Promise((resolve) => server.close(resolve));
    await Promise.allSettled([producer.close(), pool.end(), redis.quit()]);
    process.exit(0);
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

start().catch((err) => {
  console.error('Failed to start CertQueue API:', err);
  process.exit(1);
});
