import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, it, expect, beforeAll, afterAll, afterEach } from 'vitest';
import request from 'supertest';
import { QueueEvents, UnrecoverableError, Worker } from 'bullmq';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import { createRedisClient, getBullMQConnectionOptions } from '../src/queue/redis.js';
import { createProducer } from '../src/queue/producer.js';
import {
  EMAIL_QUEUE,
  PDF_QUEUE,
  emailJobId,
  pdfJobId,
} from '../src/queue/constants.js';
import { createMockEmailDriver } from '../src/email/mockDriver.js';
import { generateCertificatePdf } from '../src/services/pdfGenerator.js';
import { startPdfWorker } from '../src/workers/pdfWorker.js';
import { startEmailWorker } from '../src/workers/emailWorker.js';
import { runRecoveryOnce } from '../src/workers/recovery.js';
import { createApp } from '../src/app.js';

const config = loadConfig();

if (!config.databaseUrlTest) {
  throw new Error('DATABASE_URL_TEST must be set to run tests.');
}

async function waitForEvent(emitter, event, predicate, timeoutMs = 20000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      emitter.off(event, onEvent);
      reject(new Error(`Timed out waiting for ${event} after ${timeoutMs}ms`));
    }, timeoutMs);

    function onEvent(payload) {
      if (!predicate || predicate(payload)) {
        clearTimeout(timer);
        emitter.off(event, onEvent);
        resolve(payload);
      }
    }

    emitter.on(event, onEvent);
  });
}

async function deletePrefixKeys(redis, prefix) {
  const keys = await redis.keys(`${prefix}:*`);
  if (keys.length > 0) {
    await redis.del(...keys);
  }
  return keys.length;
}

describe('M6 Reliability & Recovery', () => {
  let pool;
  let redis;
  let storageDir;
  const createdEventIds = [];
  const basePrefix = `test_m6_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;

  beforeAll(async () => {
    await runMigrations(config.databaseUrlTest);
    pool = createPool(config.databaseUrlTest);
    redis = createRedisClient(config.redisUrl);
    storageDir = await fs.mkdtemp(path.join(os.tmpdir(), 'certqueue-m6-'));
  });

  afterEach(async () => {
    if (pool && createdEventIds.length > 0) {
      await pool.query('DELETE FROM events WHERE id = ANY($1::int[])', [
        createdEventIds,
      ]);
      createdEventIds.length = 0;
    }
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
    if (storageDir) {
      await fs.rm(storageDir, { recursive: true, force: true });
    }
  });

  async function seedEventAndCerts(eventName, participants, ageMs = 300000) {
    const {
      rows: [ev],
    } = await pool.query(
      "INSERT INTO events (name, event_date) VALUES ($1, '2026-12-10') RETURNING id",
      [eventName]
    );
    createdEventIds.push(ev.id);

    const certs = [];
    for (const p of participants) {
      const {
        rows: [cert],
      } = await pool.query(
        `INSERT INTO certificates (event_id, name, email, status, pdf_path, error, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, NOW() - ($7 * interval '1 millisecond'))
         RETURNING id, event_id, name, email, status, pdf_path, error, updated_at`,
        [
          ev.id,
          p.name,
          p.email,
          p.status || 'queued',
          p.pdf_path || null,
          p.error || null,
          ageMs,
        ]
      );
      certs.push(cert);
    }
    return { eventId: ev.id, certs };
  }

  it('queued rows with no Redis jobs get re-enqueued and finish', async () => {
    const pfx = `${basePrefix}_queued`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: pfx,
    });
    const mockDriver = createMockEmailDriver();

    const { certs } = await seedEventAndCerts('Queued Orphan', [
      { name: 'Orphan One', email: 'orphan1@example.com', status: 'queued' },
      { name: 'Orphan Two', email: 'orphan2@example.com', status: 'pending' },
    ]);

    const pdfWorker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
      storageDir,
      concurrency: 2,
    });
    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 2,
      rateMax: 10,
      rateDurationMs: 1000,
    });

    try {
      await emailEvents.waitUntilReady();
      let sent = 0;
      const done = waitForEvent(emailEvents, 'completed', () => {
        sent += 1;
        return sent === 2;
      });

      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
      });
      expect(summary.recovered).toBeGreaterThanOrEqual(2);

      await done;
      const { rows } = await pool.query(
        'SELECT status FROM certificates WHERE id = ANY($1::int[])',
        [certs.map((c) => c.id)]
      );
      expect(rows.every((r) => r.status === 'sent')).toBe(true);
    } finally {
      await emailWorker.close();
      await pdfWorker.close();
      await emailEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('Redis flushed mid-run: sweeper rebuilds and every row finishes', async () => {
    const pfx = `${basePrefix}_flush`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: pfx,
    });
    const mockDriver = createMockEmailDriver();

    const { eventId, certs } = await seedEventAndCerts('Flush Recovery', [
      { name: 'Flush 1', email: 'f1@example.com', status: 'pending' },
      { name: 'Flush 2', email: 'f2@example.com', status: 'pending' },
    ]);

    await producer.enqueuePending(eventId);
    // Delete only this test prefix's Redis keys (never FLUSHALL)
    const deleted = await deletePrefixKeys(redis, pfx);
    expect(deleted).toBeGreaterThan(0);

    // Backdate updated_at so rows look stale
    await pool.query(
      "UPDATE certificates SET updated_at = NOW() - interval '5 minutes' WHERE event_id = $1",
      [eventId]
    );

    const pdfWorker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
      storageDir,
      concurrency: 2,
    });
    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 2,
      rateMax: 10,
      rateDurationMs: 1000,
    });

    try {
      await emailEvents.waitUntilReady();
      let sent = 0;
      const done = waitForEvent(emailEvents, 'completed', () => {
        sent += 1;
        return sent === 2;
      });

      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
      });
      expect(summary.recovered).toBeGreaterThanOrEqual(2);

      await done;
      const { rows } = await pool.query(
        'SELECT status FROM certificates WHERE id = ANY($1::int[])',
        [certs.map((c) => c.id)]
      );
      expect(rows.every((r) => r.status === 'sent')).toBe(true);
    } finally {
      await emailWorker.close();
      await pdfWorker.close();
      await emailEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('stalled-too-often job (job in Redis failed, row generating) is recovered', async () => {
    const pfx = `${basePrefix}_stalled`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: pfx,
    });
    const mockDriver = createMockEmailDriver();

    const { eventId, certs } = await seedEventAndCerts('Stalled Event', [
      { name: 'Stalled User', email: 'stalled@example.com', status: 'pending' },
    ]);
    await producer.enqueuePending(eventId);

    // Simulate BullMQ failing the PDF job without DB catch running (status stays 'generating')
    const failPdfWorker = new Worker(
      PDF_QUEUE,
      async () => {
        throw new UnrecoverableError('Simulated maxStalledCount failure');
      },
      { connection: getBullMQConnectionOptions(config.redisUrl), prefix: pfx }
    );
    await waitForEvent(failPdfWorker, 'failed');
    await failPdfWorker.close();

    await pool.query(
      "UPDATE certificates SET status = 'generating', updated_at = NOW() - interval '5 minutes' WHERE id = $1",
      [certs[0].id]
    );

    let pdfWorker;
    let emailWorker;
    try {
      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
      });
      expect(summary.recovered).toBeGreaterThanOrEqual(1);

      await emailEvents.waitUntilReady();
      const done = waitForEvent(
        emailEvents,
        'completed',
        ({ jobId }) => jobId === emailJobId(certs[0].id)
      );

      pdfWorker = startPdfWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: pfx,
        storageDir,
        concurrency: 1,
      });
      emailWorker = startEmailWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: pfx,
        storageDir,
        emailDriver: mockDriver,
        concurrency: 1,
        rateMax: 10,
        rateDurationMs: 1000,
      });

      await done;
      const {
        rows: [row],
      } = await pool.query('SELECT status FROM certificates WHERE id = $1', [
        certs[0].id,
      ]);
      expect(row.status).toBe('sent');
    } finally {
      if (emailWorker) await emailWorker.close();
      if (pdfWorker) await pdfWorker.close();
      await emailEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('generated row with no email job gets an email job only', async () => {
    const pfx = `${basePrefix}_gen_only`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();

    const { eventId, certs } = await seedEventAndCerts('Gen Only', [
      {
        name: 'Gen User',
        email: 'genonly@example.com',
        status: 'generated',
      },
    ]);
    await generateCertificatePdf({
      name: 'Gen User',
      eventName: 'Gen Only',
      eventDate: '2026-12-10',
      certificateNumber: `CQ-${eventId}-${certs[0].id}`,
      outputPath: path.join(storageDir, String(eventId), `${certs[0].id}.pdf`),
    });
    await pool.query('UPDATE certificates SET pdf_path = $2 WHERE id = $1', [
      certs[0].id,
      `${eventId}/${certs[0].id}.pdf`,
    ]);

    try {
      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
      });
      expect(summary.recovered).toBeGreaterThanOrEqual(1);

      const pdfJob = await pdfQueue.getJob(pdfJobId(certs[0].id));
      const emailJob = await emailQueue.getJob(emailJobId(certs[0].id));
      expect(pdfJob).toBeUndefined();
      expect(emailJob).toBeDefined();
      expect(await emailJob.getState()).toBe('waiting');
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });

  it('sweeper twice in a row produces no duplicates and no double sends', async () => {
    const pfx = `${basePrefix}_twice`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: pfx,
    });
    const mockDriver = createMockEmailDriver();

    const { certs } = await seedEventAndCerts('Twice Event', [
      { name: 'Twice User', email: 'twice@example.com', status: 'queued' },
    ]);

    try {
      await runRecoveryOnce({ pool, producer, staleAfterMs: 60000 });
      const second = await runRecoveryOnce({ pool, producer, staleAfterMs: 60000 });
      expect(second.recovered).toBe(0);

      const pdfWorker = startPdfWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: pfx,
        storageDir,
        concurrency: 1,
      });
      const emailWorker = startEmailWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: pfx,
        storageDir,
        emailDriver: mockDriver,
        concurrency: 1,
        rateMax: 10,
        rateDurationMs: 1000,
      });

      try {
        await emailEvents.waitUntilReady();
        await waitForEvent(
          emailEvents,
          'completed',
          ({ jobId }) => jobId === emailJobId(certs[0].id)
        );
        expect(mockDriver.sentMessages).toHaveLength(1);
      } finally {
        await emailWorker.close();
        await pdfWorker.close();
      }
    } finally {
      await emailEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('two sweepers at once: only one acts via advisory lock', async () => {
    const pfx = `${basePrefix}_lock`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();

    // Hold the advisory lock on a separate connection
    const holder = await pool.connect();
    await holder.query('SELECT pg_try_advisory_lock(642026)');

    try {
      const skipped = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
      });
      expect(skipped.locked).toBe(false);
    } finally {
      await holder.query('SELECT pg_advisory_unlock(642026)');
      holder.release();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });

  it('paging reaches an orphan beyond the first page while healthy earlier rows are untouched', async () => {
    const pfx = `${basePrefix}_page`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();

    const { eventId, certs } = await seedEventAndCerts('Paging Event', [
      { name: 'Healthy 1', email: 'h1@example.com', status: 'pending' },
      { name: 'Healthy 2', email: 'h2@example.com', status: 'pending' },
      { name: 'Orphan 3', email: 'o3@example.com', status: 'queued' },
    ]);

    // Enqueue only first two (leave Orphan 3 without Redis jobs)
    await pool.query("UPDATE certificates SET status = 'queued' WHERE id = $1", [
      certs[2].id,
    ]);
    await producer.enqueuePending(eventId);
    await pool.query(
      "UPDATE certificates SET updated_at = NOW() - interval '5 minutes' WHERE event_id = $1",
      [eventId]
    );

    const { rows: beforeRows } = await pool.query(
      'SELECT id, updated_at FROM certificates WHERE id = ANY($1::int[]) ORDER BY id',
      [[certs[0].id, certs[1].id]]
    );

    try {
      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
        pageSize: 2,
      });
      expect(summary.recovered).toBeGreaterThanOrEqual(1);

      const orphanPdf = await pdfQueue.getJob(pdfJobId(certs[2].id));
      expect(orphanPdf).toBeDefined();

      // Healthy rows must NOT have updated_at modified
      const { rows: afterRows } = await pool.query(
        'SELECT id, updated_at FROM certificates WHERE id = ANY($1::int[]) ORDER BY id',
        [[certs[0].id, certs[1].id]]
      );
      expect(afterRows[0].updated_at.getTime()).toBe(
        beforeRows[0].updated_at.getTime()
      );
      expect(afterRows[1].updated_at.getTime()).toBe(
        beforeRows[1].updated_at.getTime()
      );
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });

  it('partial Redis loss: email parent in waiting-children with missing PDF child is recovered', async () => {
    const pfx = `${basePrefix}_partial`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix: pfx });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: pfx,
    });
    const mockDriver = createMockEmailDriver();

    const { eventId, certs } = await seedEventAndCerts('Partial Loss', [
      { name: 'Partial User', email: 'partial@example.com', status: 'pending' },
    ]);
    await producer.enqueuePending(eventId);

    // Delete only the PDF child key in Redis, leaving email parent in waiting-children
    await redis.del(`${pfx}:${PDF_QUEUE}:${pdfJobId(certs[0].id)}`);
    const emailJobBefore = await emailQueue.getJob(emailJobId(certs[0].id));
    expect(await emailJobBefore.getState()).toBe('waiting-children');
    await pool.query(
      "UPDATE certificates SET updated_at = NOW() - interval '5 minutes' WHERE id = $1",
      [certs[0].id]
    );

    let pdfWorker;
    let emailWorker;
    try {
      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: 60000,
      });
      expect(summary.recovered).toBeGreaterThanOrEqual(1);

      await emailEvents.waitUntilReady();
      const done = waitForEvent(
        emailEvents,
        'completed',
        ({ jobId }) => jobId === emailJobId(certs[0].id)
      );

      pdfWorker = startPdfWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: pfx,
        storageDir,
        concurrency: 1,
      });
      emailWorker = startEmailWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: pfx,
        storageDir,
        emailDriver: mockDriver,
        concurrency: 1,
        rateMax: 10,
        rateDurationMs: 1000,
      });

      await done;
      const {
        rows: [row],
      } = await pool.query('SELECT status FROM certificates WHERE id = $1', [
        certs[0].id,
      ]);
      expect(row.status).toBe('sent');
    } finally {
      if (emailWorker) await emailWorker.close();
      if (pdfWorker) await pdfWorker.close();
      await emailEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('failed re-add reverts the row so the next pass retries', async () => {
    const pfx = `${basePrefix}_revert`;
    const realProducer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
    });
    const { pdfQueue, emailQueue } = realProducer.getQueues();
    const { certs } = await seedEventAndCerts('Revert Event', [
      { name: 'Revert User', email: 'revert@example.com', status: 'pending' },
    ]);

    const flakyProducer = {
      ...realProducer,
      enqueueFlowsForIds: async () => {
        throw new Error('Transient Redis add error');
      },
    };

    try {
      const first = await runRecoveryOnce({
        pool,
        producer: flakyProducer,
        staleAfterMs: 60000,
      });
      expect(first.failed).toBe(1);

      const {
        rows: [afterFail],
      } = await pool.query('SELECT status FROM certificates WHERE id = $1', [
        certs[0].id,
      ]);
      expect(afterFail.status).toBe('pending');

      await pool.query(
        "UPDATE certificates SET updated_at = NOW() - interval '5 minutes' WHERE id = $1",
        [certs[0].id]
      );

      const second = await runRecoveryOnce({
        pool,
        producer: realProducer,
        staleAfterMs: 60000,
      });
      expect(second.recovered).toBeGreaterThanOrEqual(1);

      const {
        rows: [afterRecover],
      } = await pool.query('SELECT status FROM certificates WHERE id = $1', [
        certs[0].id,
      ]);
      expect(afterRecover.status).toBe('queued');
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await realProducer.close();
    }
  });

  it('Redis unreachable: recovery pass logs and returns without throwing', async () => {
    const deadProducer = createProducer({
      pool,
      redisUrl: 'redis://127.0.0.1:6399',
      prefix: `${basePrefix}_dead`,
    });

    await seedEventAndCerts('Dead Redis Event', [
      { name: 'Dead User', email: 'dead@example.com', status: 'queued' },
    ]);

    try {
      const summary = await runRecoveryOnce({
        pool,
        producer: deadProducer,
        staleAfterMs: 60000,
      });
      expect(summary.locked).toBe(true);
      expect(summary.redisError).toBe(true);
    } finally {
      await deadProducer.close();
    }
  });

  it('POST /events/:id/retry-failed resets eligible errors, skips ineligible, and is idempotent', async () => {
    const pfx = `${basePrefix}_retry_api`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const TEST_AUTH = { user: 'admin', pass: 'test-pass' };
    const AUTH_HEADER = `Basic ${Buffer.from('admin:test-pass').toString('base64')}`;
    const app = createApp({ pool, redis, producer, auth: TEST_AUTH });

    const { eventId, certs } = await seedEventAndCerts('Retry API Event', [
      {
        name: 'Elig PDF',
        email: 'epdf@example.com',
        status: 'failed',
        error: 'PDF generation failed',
      },
      {
        name: 'Elig Email',
        email: 'eemail@example.com',
        status: 'failed',
        error: 'Email delivery failed',
      },
      {
        name: 'Elig Missing',
        email: 'emiss@example.com',
        status: 'failed',
        error: 'Certificate PDF missing',
      },
      {
        name: 'Inelig Font',
        email: 'ifont@example.com',
        status: 'failed',
        error: 'Name contains characters the certificate font cannot render',
      },
      {
        name: 'Inelig Reject',
        email: 'irej@example.com',
        status: 'failed',
        error: 'Email delivery rejected',
      },
    ]);

    try {
      const first = await request(app)
        .post(`/events/${eventId}/retry-failed`)
        .set('Authorization', AUTH_HEADER)
        .set('X-CertQueue-Client', '1');
      expect(first.status).toBe(200);
      expect(first.body).toEqual({
        reset: 3,
        skipped_ineligible: 2,
        enqueued: 3,
        enqueue_failed: false,
      });

      const { rows } = await pool.query(
        'SELECT status, error FROM certificates WHERE event_id = $1 ORDER BY id',
        [eventId]
      );
      expect(rows.slice(0, 3).map((r) => r.status)).toEqual([
        'queued',
        'queued',
        'queued',
      ]);
      expect(rows[3]).toEqual({
        status: 'failed',
        error: 'Name contains characters the certificate font cannot render',
      });
      expect(rows[4]).toEqual({
        status: 'failed',
        error: 'Email delivery rejected',
      });

      // Idempotent second call
      const second = await request(app)
        .post(`/events/${eventId}/retry-failed`)
        .set('Authorization', AUTH_HEADER)
        .set('X-CertQueue-Client', '1');
      expect(second.status).toBe(200);
      expect(second.body).toEqual({
        reset: 0,
        skipped_ineligible: 2,
        enqueued: 0,
        enqueue_failed: false,
      });
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });

  it('POST /events/:id/retry-failed returns enqueue_failed true when enqueue fails', async () => {
    const failingProducer = {
      async removeJobsForCertificate() {
        throw new Error('Redis connection refused');
      },
      async enqueuePending() {
        return { enqueued: 0, enqueue_failed: true };
      },
    };
    const TEST_AUTH = { user: 'admin', pass: 'test-pass' };
    const AUTH_HEADER = `Basic ${Buffer.from('admin:test-pass').toString('base64')}`;
    const app = createApp({ pool, redis, producer: failingProducer, auth: TEST_AUTH });

    const { eventId } = await seedEventAndCerts('Retry Fail Event', [
      {
        name: 'Retry Fail User',
        email: 'rfail@example.com',
        status: 'failed',
        error: 'Email delivery failed',
      },
    ]);

    const res = await request(app)
      .post(`/events/${eventId}/retry-failed`)
      .set('Authorization', AUTH_HEADER)
      .set('X-CertQueue-Client', '1');
    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      reset: 1,
      skipped_ineligible: 0,
      enqueued: 0,
      enqueue_failed: true,
    });

    const { rows } = await pool.query(
      'SELECT status, error FROM certificates WHERE event_id = $1',
      [eventId]
    );
    expect(rows).toEqual([{ status: 'pending', error: null }]);
  });

  it('retention settings are present on both PDF and email jobs', async () => {
    const pfx = `${basePrefix}_retention`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();

    const { eventId, certs } = await seedEventAndCerts('Retention Event', [
      { name: 'Ret User', email: 'ret@example.com', status: 'pending' },
    ]);

    try {
      await producer.enqueuePending(eventId);
      const pdfJob = await pdfQueue.getJob(pdfJobId(certs[0].id));
      const emailJob = await emailQueue.getJob(emailJobId(certs[0].id));

      expect(pdfJob.opts.removeOnComplete).toEqual({ age: 3600, count: 1000 });
      expect(pdfJob.opts.removeOnFail).toEqual({ age: 604800, count: 5000 });
      expect(emailJob.opts.removeOnComplete).toEqual({ age: 3600, count: 1000 });
      expect(emailJob.opts.removeOnFail).toEqual({ age: 604800, count: 5000 });
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });

  it('consecutive recovery runs advance the cursor under a tiny budget and cover all stale rows', async () => {
    const pfx = `${basePrefix}_cursor`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: pfx,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();

    const rows = Array.from({ length: 8 }, (_, idx) => ({
      name: `Cursor ${idx + 1}`,
      email: `cursor${idx + 1}@example.com`,
      status: 'queued',
    }));
    const { certs } = await seedEventAndCerts('Cursor Event', rows);

    // Wrap enqueueFlowsForIds with a small delay so a 40ms budget runs out mid-backlog
    const slowProducer = {
      ...producer,
      async enqueueFlowsForIds(ids) {
        await new Promise((r) => setTimeout(r, 75));
        return producer.enqueueFlowsForIds(ids);
      },
    };

    try {
      const cursors = [];
      let cursor = 0;
      let totalRecovered = 0;
      let passes = 0;

      do {
        const summary = await runRecoveryOnce({
          pool,
          producer: slowProducer,
          staleAfterMs: 60000,
          pageSize: 2,
          runBudgetMs: 120,
          startAfterId: cursor,
        });
        passes += 1;
        cursors.push(summary.nextCursor);
        totalRecovered += summary.recovered;
        cursor = summary.nextCursor;
      } while (cursor !== 0 && passes < 20);

      expect(passes).toBeGreaterThan(1);
      expect(cursors[0]).toBeGreaterThan(0);
      expect(cursor).toBe(0);
      expect(totalRecovered).toBe(8);

      for (const c of certs) {
        const pdfJob = await pdfQueue.getJob(pdfJobId(c.id));
        const emailJob = await emailQueue.getJob(emailJobId(c.id));
        expect(pdfJob).not.toBeNull();
        expect(emailJob).not.toBeNull();
      }
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });
});
