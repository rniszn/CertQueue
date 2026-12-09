import Redis from 'ioredis';

/**
 * Creates a Redis client configured for BullMQ compatibility and health checks.
 */
export function createRedisClient(redisUrl, overrides = {}) {
  return new Redis(redisUrl, {
    maxRetriesPerRequest: null,
    ...overrides,
  });
}

/**
 * Parses a Redis URL into plain connection options for BullMQ
 * so BullMQ uses its own bundled ioredis version.
 */
export function getBullMQConnectionOptions(redisUrl, overrides = {}) {
  const parsed = new URL(redisUrl);
  const options = {
    host: parsed.hostname,
    port: Number(parsed.port) || 6379,
    maxRetriesPerRequest: null,
    ...overrides,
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
 * Verifies Redis connectivity via PING with a short timeout so health checks
 * fail fast instead of hanging on ioredis offline queuing.
 */
export async function checkRedisHealth(redis, timeoutMs = 1500) {
  if (['reconnecting', 'end', 'close'].includes(redis.status)) {
    throw new Error(`Redis connection is ${redis.status}`);
  }

  let timer;
  try {
    const reply = await Promise.race([
      redis.ping(),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('Redis PING timeout')), timeoutMs);
      }),
    ]);

    if (reply !== 'PONG') {
      throw new Error(`Unexpected Redis PING reply: ${reply}`);
    }
    return true;
  } finally {
    clearTimeout(timer);
  }
}
