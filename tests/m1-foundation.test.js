import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import request from 'supertest';
import { Queue } from 'bullmq';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import {
  createRedisClient,
  getBullMQConnectionOptions,
} from '../src/queue/redis.js';
import { createApp } from '../src/app.js';

const config = loadConfig();

if (!config.databaseUrlTest) {
  throw new Error('DATABASE_URL_TEST must be set to run tests.');
}

describe('M1 Foundation', () => {
  let pool;
  let redis;
  let app;
  const createdEventIds = [];

  beforeAll(async () => {
    await runMigrations(config.databaseUrlTest);
    pool = createPool(config.databaseUrlTest);
    redis = createRedisClient(config.redisUrl);
    app = createApp({ pool, redis, auth: { user: 'admin', pass: 'test-pass' } });
  });

  afterAll(async () => {
    if (pool) {
      if (createdEventIds.length > 0) {
        await pool.query('DELETE FROM events WHERE id = ANY($1::int[])', [
          createdEventIds,
        ]);
      }
      await pool.end();
    }
    if (redis) {
      await redis.quit();
    }
  });

  it('validates required environment variables', () => {
    expect(() => loadConfig({ REDIS_URL: 'redis://127.0.0.1:6379' })).toThrow(
      'Missing required environment variable: DATABASE_URL'
    );
    expect(() =>
      loadConfig({ DATABASE_URL: 'postgres://localhost/db' })
    ).toThrow('Missing required environment variable: REDIS_URL');
  });

  it('runs migrations idempotently on the test database', async () => {
    const secondRun = await runMigrations(config.databaseUrlTest);
    expect(secondRun).toEqual([]);
  });

  it('enforces schema constraints on events and certificates', async () => {
    const {
      rows: [event],
    } = await pool.query(
      "INSERT INTO events (name, event_date) VALUES ($1, $2) RETURNING id",
      ['Test Tech Fest', '2026-12-15']
    );
    createdEventIds.push(event.id);

    await pool.query(
      "INSERT INTO certificates (event_id, name, email) VALUES ($1, $2, $3)",
      [event.id, 'Asha Rao', 'asha@example.com']
    );

    // Duplicate (event_id, email) must fail with unique_violation (23505)
    await expect(
      pool.query(
        "INSERT INTO certificates (event_id, name, email) VALUES ($1, $2, $3)",
        [event.id, 'Asha Duplicate', 'asha@example.com']
      )
    ).rejects.toMatchObject({ code: '23505' });

    // Invalid status must fail with check_violation (23514)
    await expect(
      pool.query(
        "INSERT INTO certificates (event_id, name, email, status) VALUES ($1, $2, $3, $4)",
        [event.id, 'Bad Status', 'bad@example.com', 'unknown_status']
      )
    ).rejects.toMatchObject({ code: '23514' });
  });

  it('connects to Redis configured with maxmemory-policy noeviction', async () => {
    const pong = await redis.ping();
    expect(pong).toBe('PONG');

    const policy = await redis.config('GET', 'maxmemory-policy');
    expect(policy[1]).toBe('noeviction');
  });

  it('supports BullMQ Queue add, read, and remove on Redis', async () => {
    const queueName = `m1_health_check_${Date.now()}`;
    const queue = new Queue(queueName, {
      connection: getBullMQConnectionOptions(config.redisUrl),
    });

    try {
      const added = await queue.add('ping-job', { hello: 'certqueue' });
      const fetched = await queue.getJob(added.id);

      expect(fetched).not.toBeNull();
      expect(fetched.name).toBe('ping-job');
      expect(fetched.data).toEqual({ hello: 'certqueue' });

      await fetched.remove();
      const afterRemove = await queue.getJob(added.id);
      expect(afterRemove).toBeUndefined();
    } finally {
      await queue.obliterate({ force: true });
      await queue.close();
    }
  });

  it('GET /health returns 200 when Postgres and Redis are up', async () => {
    const res = await request(app).get('/health');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      status: 'ok',
      postgres: 'up',
      redis: 'up',
    });
  });
});
