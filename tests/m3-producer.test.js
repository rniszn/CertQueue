import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import request from 'supertest';
import { FlowProducer } from 'bullmq';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import {
  createRedisClient,
  getBullMQConnectionOptions,
} from '../src/queue/redis.js';
import { createProducer } from '../src/queue/producer.js';
import {
  ALL_STATUSES,
  emailJobId,
  pdfJobId,
} from '../src/queue/constants.js';
import { createApp } from '../src/app.js';

const config = loadConfig();
const TEST_AUTH = { user: 'admin', pass: 'test-pass' };
const AUTH_HEADER = 'Basic ' + Buffer.from('admin:test-pass').toString('base64');
function authed(targetApp) {
  return {
    get: (u) => request(targetApp).get(u).set('Authorization', AUTH_HEADER),
    post: (u) => request(targetApp).post(u).set('Authorization', AUTH_HEADER).set('X-CertQueue-Client', '1'),
  };
}

if (!config.databaseUrlTest) {
  throw new Error('DATABASE_URL_TEST must be set to run tests.');
}

describe('M3 Producer & Progress', () => {
  let pool;
  let redis;
  let producer;
  let app;
  const prefix = `test_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const createdEventIds = [];

  beforeAll(async () => {
    await runMigrations(config.databaseUrlTest);
    pool = createPool(config.databaseUrlTest);
    redis = createRedisClient(config.redisUrl);
    producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix,
    });
    app = createApp({ pool, redis, producer, auth: TEST_AUTH });
  });

  afterAll(async () => {
    if (producer) {
      const { pdfQueue, emailQueue } = producer.getQueues();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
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

  async function createEvent(name = 'M3 Test Event') {
    const res = await authed(app)
      .post('/events')
      .send({ name, event_date: '2026-12-20' });
    expect(res.status).toBe(201);
    createdEventIds.push(res.body.id);
    return res.body.id;
  }

  it('enqueues 3 PDF waiting jobs and 3 email waiting-children jobs with only certificateId', async () => {
    const eventId = await createEvent('Flow Shape Event');
    const csv = [
      'name,email',
      'Alice,alice@example.com',
      'Bob,bob@example.com',
      'Carol,carol@example.com',
    ].join('\n');

    const uploadRes = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', Buffer.from(csv), {
        filename: 'three.csv',
        contentType: 'text/csv',
      });

    expect(uploadRes.status).toBe(200);
    expect(uploadRes.body.accepted).toBe(3);
    expect(uploadRes.body.enqueued).toBe(3);
    expect(uploadRes.body.enqueue_failed).toBe(false);

    const { rows: certs } = await pool.query(
      'SELECT id, status FROM certificates WHERE event_id = $1 ORDER BY id',
      [eventId]
    );
    expect(certs).toHaveLength(3);
    expect(certs.every((c) => c.status === 'queued')).toBe(true);

    const { pdfQueue, emailQueue } = producer.getQueues();
    for (const cert of certs) {
      const pdfJob = await pdfQueue.getJob(pdfJobId(cert.id));
      const emailJob = await emailQueue.getJob(emailJobId(cert.id));

      expect(pdfJob).toBeDefined();
      expect(emailJob).toBeDefined();
      expect(await pdfJob.getState()).toBe('waiting');
      expect(await emailJob.getState()).toBe('waiting-children');
      expect(pdfJob.parent?.id).toBe(emailJob.id);

      // Assert job data contains ONLY certificateId (no PII)
      expect(pdfJob.data).toEqual({ certificateId: cert.id });
      expect(emailJob.data).toEqual({ certificateId: cert.id });
      expect(JSON.stringify(pdfJob.data)).not.toContain('example.com');
      expect(JSON.stringify(emailJob.data)).not.toContain('Alice');
    }

    // Calling enqueuePending twice creates no duplicates
    const secondEnqueue = await producer.enqueuePending(eventId);
    expect(secondEnqueue).toEqual({ enqueued: 0, enqueue_failed: false });

    // Re-uploading the same file enqueues nothing new
    const reupload = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', Buffer.from(csv), {
        filename: 'three.csv',
        contentType: 'text/csv',
      });
    expect(reupload.status).toBe(200);
    expect(reupload.body.accepted).toBe(0);
    expect(reupload.body.skipped_existing).toBe(3);
    expect(reupload.body.enqueued).toBe(0);
    expect(reupload.body.enqueue_failed).toBe(false);
  });

  it('claims rows as queued in DB before addBulk runs', async () => {
    const eventId = await createEvent('Claim First Event');
    await pool.query(
      "INSERT INTO certificates (event_id, name, email, status) VALUES ($1, 'Dave', 'dave@example.com', 'pending')",
      [eventId]
    );

    const localPrefix = `${prefix}_claim`;
    const realFlow = new FlowProducer({
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: localPrefix,
    });
    let statusesDuringAddBulk = [];
    const spyFlow = {
      addBulk: async (trees) => {
        const { rows } = await pool.query(
          'SELECT status FROM certificates WHERE event_id = $1',
          [eventId]
        );
        statusesDuringAddBulk = rows.map((r) => r.status);
        return realFlow.addBulk(trees);
      },
    };

    const localProducer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: localPrefix,
      flowProducer: spyFlow,
    });

    try {
      await realFlow.waitUntilReady();
      const res = await localProducer.enqueuePending(eventId);
      expect(res).toEqual({ enqueued: 1, enqueue_failed: false });
      expect(statusesDuringAddBulk).toEqual(['queued']);
    } finally {
      const { pdfQueue, emailQueue } = localProducer.getQueues();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await localProducer.close();
      await realFlow.close();
    }
  });

  it('reverts a failed chunk to pending and returns partial enqueued count', async () => {
    const eventId = await createEvent('Partial Chunk Event');
    const values = [];
    for (let i = 1; i <= 505; i++) {
      values.push(`(${eventId}, 'User ${i}', 'chunk${i}@example.com', 'pending')`);
    }
    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status) VALUES ${values.join(',')}`
    );

    const localPrefix = `${prefix}_chunk`;
    const realFlow = new FlowProducer({
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: localPrefix,
    });
    let callCount = 0;
    const flakyFlow = {
      addBulk: async (trees) => {
        callCount += 1;
        if (callCount === 2) {
          throw new Error('Redis connection lost on chunk 2');
        }
        return realFlow.addBulk(trees);
      },
    };

    const localProducer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: localPrefix,
      flowProducer: flakyFlow,
    });

    try {
      await realFlow.waitUntilReady();
      const res = await localProducer.enqueuePending(eventId);
      expect(res).toEqual({ enqueued: 500, enqueue_failed: true });

      const { rows } = await pool.query(
        'SELECT status, COUNT(*)::int AS count FROM certificates WHERE event_id = $1 GROUP BY status',
        [eventId]
      );
      const map = Object.fromEntries(rows.map((r) => [r.status, r.count]));
      expect(map.queued).toBe(500);
      expect(map.pending).toBe(5);
    } finally {
      const { pdfQueue, emailQueue } = localProducer.getQueues();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await localProducer.close();
      await realFlow.close();
    }
  });

  it('handles concurrent enqueuePending calls safely with Promise.all', async () => {
    const eventId = await createEvent('Concurrent Claim Event');
    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status)
       VALUES ($1, 'Eve', 'eve@example.com', 'pending'),
              ($1, 'Frank', 'frank@example.com', 'pending')`,
      [eventId]
    );

    const localPrefix = `${prefix}_concurrent`;
    const localProducer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: localPrefix,
    });

    try {
      const [r1, r2] = await Promise.all([
        localProducer.enqueuePending(eventId),
        localProducer.enqueuePending(eventId),
      ]);

      expect(r1.enqueued + r2.enqueued).toBe(2);
      expect(r1.enqueue_failed).toBe(false);
      expect(r2.enqueue_failed).toBe(false);

      const { pdfQueue, emailQueue } = localProducer.getQueues();
      const pdfCounts = await pdfQueue.getJobCounts();
      const emailCounts = await emailQueue.getJobCounts();
      expect(pdfCounts.waiting).toBe(2);
      expect(emailCounts['waiting-children']).toBe(2);
    } finally {
      const { pdfQueue, emailQueue } = localProducer.getQueues();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await localProducer.close();
    }
  });

  it('never claims rows marked sent or failed', async () => {
    const eventId = await createEvent('Terminal Status Guard');
    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status)
       VALUES ($1, 'Sent User', 'sent@example.com', 'sent'),
              ($1, 'Failed User', 'failed@example.com', 'failed')`,
      [eventId]
    );

    const res = await producer.enqueuePending(eventId);
    expect(res).toEqual({ enqueued: 0, enqueue_failed: false });

    const { rows } = await pool.query(
      'SELECT email, status FROM certificates WHERE event_id = $1 ORDER BY email',
      [eventId]
    );
    expect(rows).toEqual([
      { email: 'failed@example.com', status: 'failed' },
      { email: 'sent@example.com', status: 'sent' },
    ]);
  });

  it('returns 200 with enqueue_failed true when producer fails, and recovers later', async () => {
    const failingProducer = {
      enqueuePending: async () => {
        throw new Error('Redis down');
      },
    };
    const failingApp = createApp({ pool, redis, producer: failingProducer, auth: TEST_AUTH });

    const eventId = await createEvent('Failing Producer Event');
    const csv = 'name,email\nGrace,grace@example.com\n';

    const uploadRes = await authed(failingApp)
      .post(`/events/${eventId}/upload`)
      .attach('file', Buffer.from(csv), {
        filename: 'grace.csv',
        contentType: 'text/csv',
      });

    expect(uploadRes.status).toBe(200);
    expect(uploadRes.body.accepted).toBe(1);
    expect(uploadRes.body.enqueued).toBe(0);
    expect(uploadRes.body.enqueue_failed).toBe(true);

    const {
      rows: [cert],
    } = await pool.query(
      'SELECT status FROM certificates WHERE event_id = $1',
      [eventId]
    );
    expect(cert.status).toBe('pending');

    // Later recovery enqueues it
    const recovered = await producer.enqueuePending(eventId);
    expect(recovered).toEqual({ enqueued: 1, enqueue_failed: false });
  });

  it('fails fast without hanging when Redis is unreachable', async () => {
    const eventId = await createEvent('Stopped Redis Event');
    await pool.query(
      "INSERT INTO certificates (event_id, name, email, status) VALUES ($1, 'Heidi', 'heidi@example.com', 'pending')",
      [eventId]
    );

    const deadProducer = createProducer({
      pool,
      redisUrl: 'redis://127.0.0.1:6399',
      prefix: `${prefix}_dead`,
    });

    const start = Date.now();
    try {
      const res = await deadProducer.enqueuePending(eventId);
      const elapsedMs = Date.now() - start;

      expect(res).toEqual({ enqueued: 0, enqueue_failed: true });
      expect(elapsedMs).toBeLessThan(3000);

      const {
        rows: [cert],
      } = await pool.query(
        'SELECT status FROM certificates WHERE event_id = $1',
        [eventId]
      );
      expect(cert.status).toBe('pending');
    } finally {
      await deadProducer.close();
    }
  });

  it('GET /events/:id/progress returns counts for all statuses, 404, and 400', async () => {
    const eventId = await createEvent('Progress Event');
    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status)
       VALUES ($1, 'U1', 'u1@example.com', 'pending'),
              ($1, 'U2', 'u2@example.com', 'queued'),
              ($1, 'U3', 'u3@example.com', 'sent'),
              ($1, 'U4', 'u4@example.com', 'sent')`,
      [eventId]
    );

    const res = await authed(app).get(`/events/${eventId}/progress`);
    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      event_id: eventId,
      total: 4,
      counts: Object.fromEntries(
        ALL_STATUSES.map((s) => [
          s,
          s === 'pending' ? 1 : s === 'queued' ? 1 : s === 'sent' ? 2 : 0,
        ])
      ),
    });

    const notFound = await authed(app).get('/events/999999/progress');
    expect(notFound.status).toBe(404);

    const badId = await authed(app).get('/events/abc/progress');
    expect(badId.status).toBe(400);
  });
});
