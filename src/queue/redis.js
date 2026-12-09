import Redis from 'ioredis';

/**
 * Creates a Redis client configured for BullMQ compatibility and health checks.
 */
export function createRedisClient(redisUrl) {
  return new Redis(redisUrl, {
    maxRetriesPerRequest: null,
  });
}

/**
 * Parses a Redis URL into plain connection options for BullMQ
 * so BullMQ uses its own bundled ioredis version.
 */
export function getBullMQConnectionOptions(redisUrl) {
  const parsed = new URL(redisUrl);
  const options = {
    host: parsed.hostname,
    port: Number(parsed.port) || 6379,
    maxRetriesPerRequest: null,
  };

  if (parsed.username) {
    options.username = decodeURIComponent(parsed.username);
  }
  if (parsed.password) {
    options.password = decodeURIComponent(parsed.password);
  }
  if (parsed.pathname && parsed.pathname.length > 1) {
    const db = Number(parsed.pathname.slice(1));
    if (!Number.isNaN(db)) {
      options.db = db;
    }
  }

  return options;
}

/**
 * Verifies Redis connectivity via PING.
 */
export async function checkRedisHealth(redis) {
  const reply = await redis.ping();
  if (reply !== 'PONG') {
    throw new Error(`Unexpected Redis PING reply: ${reply}`);
  }
  return true;
}
