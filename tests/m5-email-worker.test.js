import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, it, expect, beforeAll, afterAll, vi } from 'vitest';
import { Queue, QueueEvents, UnrecoverableError } from 'bullmq';
import { loadConfig, validateSmtpConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import { classifyEmailError } from '../src/email/classify.js';
import { createMockEmailDriver } from '../src/email/mockDriver.js';
import { createSmtpEmailDriver } from '../src/email/smtpDriver.js';
import { createEmailDriver } from '../src/email/driver.js';
import { createProducer } from '../src/queue/producer.js';
import {
  EMAIL_JOB_NAME,
  EMAIL_QUEUE,
  PDF_QUEUE,
  emailJobId,
  pdfJobId,
} from '../src/queue/constants.js';
import { getBullMQConnectionOptions } from '../src/queue/redis.js';
import { generateCertificatePdf } from '../src/services/pdfGenerator.js';
import { startPdfWorker } from '../src/workers/pdfWorker.js';
import { processEmailJob } from '../src/workers/emailProcessor.js';
import { startEmailWorker } from '../src/workers/emailWorker.js';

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

describe('M5 Email Classifier & Config (unit)', () => {
  it('classifies SMTP 5xx vs rate-limit/transient/network/auth errors accurately', () => {
    const err = (props) => Object.assign(new Error(props.message || 'smtp err'), props);

    expect(
      classifyEmailError(
        err({ responseCode: 550, response: '550 5.1.1 user unknown' })
      )
    ).toBe('permanent');
    expect(
      classifyEmailError(
        err({
          responseCode: 550,
          response: '550 5.1.1 recipient address rejected, mailbox separate',
        })
      )
    ).toBe('permanent');
    expect(
      classifyEmailError(err({ responseCode: 553, response: '553 relay denied' }))
    ).toBe('permanent');
    expect(
      classifyEmailError(
        err({ responseCode: 552, response: '552 5.2.2 mailbox over quota' })
      )
    ).toBe('permanent');
    expect(
      classifyEmailError(
        err({ responseCode: 552, response: '552 message size exceeds limit' })
      )
    ).toBe('permanent');

    expect(
      classifyEmailError(
        err({ responseCode: 550, response: '550 5.7.0 Too many emails per second' })
      )
    ).toBe('rate_limited');
    expect(
      classifyEmailError(err({ responseCode: 421, response: '421 try later' }))
    ).toBe('transient');
    expect(
      classifyEmailError(
        err({ responseCode: 452, response: '452 4.2.2 over quota' })
      )
    ).toBe('rate_limited');
    expect(classifyEmailError(err({ code: 'ECONNECTION' }))).toBe('transient');
    expect(classifyEmailError(err({ code: 'EAUTH' }))).toBe('transient');
    expect(classifyEmailError(new Error('plain error'))).toBe('transient');
  });

  it('validates positive integer rate/concurrency config and SMTP startup requirements', () => {
    const base = {
      DATABASE_URL: 'postgres://localhost/db',
      REDIS_URL: 'redis://127.0.0.1:6379',
    };
    expect(() => loadConfig({ ...base, EMAIL_RATE_MAX: '0' })).toThrow(
      'EMAIL_RATE_MAX must be a positive integer'
    );
    expect(() =>
      loadConfig({ ...base, EMAIL_RATE_DURATION_MS: '-5' })
    ).toThrow('EMAIL_RATE_DURATION_MS must be a positive integer');
    expect(() =>
      loadConfig({ ...base, EMAIL_WORKER_CONCURRENCY: 'abc' })
    ).toThrow('EMAIL_WORKER_CONCURRENCY must be a positive integer');
    expect(() =>
      loadConfig({ ...base, EMAIL_RATE_LIMIT_BACKOFF_MS: '0' })
    ).toThrow('EMAIL_RATE_LIMIT_BACKOFF_MS must be a positive integer');
    expect(() =>
      loadConfig({ ...base, EMAIL_MAX_RATE_LIMIT_DEFERRALS: '0' })
    ).toThrow('EMAIL_MAX_RATE_LIMIT_DEFERRALS must be a positive integer');

    const mockCfg = loadConfig({ ...base, EMAIL_DRIVER: 'mock' });
    expect(() => createEmailDriver(mockCfg)).not.toThrow();

    const smtpCfg = loadConfig({ ...base, EMAIL_DRIVER: 'smtp' });
    expect(() => validateSmtpConfig(smtpCfg, { ...base })).toThrow(
      /Missing required SMTP environment variables/
    );
  });

  it('smtp driver builds correct headers, body, and attachment with a stub transport', async () => {
    const sent = [];
    const stubTransport = {
      verify: async () => true,
      sendMail: async (msg) => {
        sent.push(msg);
        return { messageId: msg.messageId };
      },
      close: () => {},
    };

    const driver = createSmtpEmailDriver({
      host: 'localhost',
      port: 2525,
      user: 'u',
      pass: 'p',
      from: 'CertQueue <no-reply@certqueue.local>',
      transport: stubTransport,
    });

    await driver.verify();
    await driver.send({
      to: 'stub@example.com',
      subject: 'Your certificate for Test',
      text: 'plain',
      html: '<p>html</p>',
      attachments: [{ filename: 'certificate-1.pdf', path: '/tmp/1.pdf' }],
      messageId: '<cert-1@certqueue.local>',
    });

    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({
      from: 'CertQueue <no-reply@certqueue.local>',
      to: 'stub@example.com',
      subject: 'Your certificate for Test',
      messageId: '<cert-1@certqueue.local>',
      attachments: [{ filename: 'certificate-1.pdf', path: '/tmp/1.pdf' }],
    });
  });
});

describe('M5 Email Worker & Migration (integration)', () => {
  let pool;
  let storageDir;
  const createdEventIds = [];
  const basePrefix = `test_m5_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;

  beforeAll(async () => {
    await runMigrations(config.databaseUrlTest);
    pool = createPool(config.databaseUrlTest);
    storageDir = await fs.mkdtemp(path.join(os.tmpdir(), 'certqueue-m5-'));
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
    if (storageDir) {
      await fs.rm(storageDir, { recursive: true, force: true });
    }
  });

  async function seedEventAndCerts(eventName, eventDate, participants) {
    const {
      rows: [ev],
    } = await pool.query(
      'INSERT INTO events (name, event_date) VALUES ($1, $2) RETURNING id',
      [eventName, eventDate]
    );
    createdEventIds.push(ev.id);

    const certs = [];
    for (const p of participants) {
      const {
        rows: [cert],
      } = await pool.query(
        'INSERT INTO certificates (event_id, name, email, status, pdf_path) VALUES ($1, $2, $3, $4, $5) RETURNING id, event_id, name, email, status, pdf_path',
        [ev.id, p.name, p.email, p.status || 'generated', p.pdf_path || null]
      );
      certs.push(cert);
    }
    return { eventId: ev.id, certs };
  }

  async function createValidPdfForCert(eventId, certId, name, eventName) {
    const relPath = `${eventId}/${certId}.pdf`;
    const absPath = path.join(storageDir, String(eventId), `${certId}.pdf`);
    await generateCertificatePdf({
      name,
      eventName,
      eventDate: '2026-12-09',
      certificateNumber: `CQ-${eventId}-${certId}`,
      outputPath: absPath,
    });
    await pool.query('UPDATE certificates SET pdf_path = $2 WHERE id = $1', [
      certId,
      relPath,
    ]);
    return { relPath, absPath };
  }

  it('applies migration 002_add_sent_at and verifies sent_at column exists', async () => {
    const { rows: migRows } = await pool.query(
      "SELECT filename FROM schema_migrations WHERE filename = '002_add_sent_at.sql'"
    );
    expect(migRows).toHaveLength(1);

    const { rows: colRows } = await pool.query(
      `SELECT column_name, data_type
       FROM information_schema.columns
       WHERE table_name = 'certificates' AND column_name = 'sent_at'`
    );
    expect(colRows).toHaveLength(1);
  });

  it('producer sets attempts 5 and exponential backoff 5000 on email parent only', async () => {
    const optPrefix = `${basePrefix}_opts`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: optPrefix,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();

    try {
      const { eventId, certs } = await seedEventAndCerts(
        'Options Event',
        '2026-12-20',
        [{ name: 'Opt User', email: 'opt@example.com', status: 'pending' }]
      );

      await producer.enqueuePending(eventId);
      const emailJob = await emailQueue.getJob(emailJobId(certs[0].id));
      const pdfJob = await pdfQueue.getJob(pdfJobId(certs[0].id));

      expect(emailJob.opts.attempts).toBe(5);
      expect(emailJob.opts.backoff).toEqual({
        type: 'exponential',
        delay: 5000,
      });
      expect(pdfJob.opts.attempts).toBe(0);
    } finally {
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  });

  it('happy path through REAL flow (PDF worker + email worker + Redis + Postgres) marks all rows sent', async () => {
    const flowPrefix = `${basePrefix}_happy`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: flowPrefix,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: flowPrefix,
    });
    const mockDriver = createMockEmailDriver();

    const { eventId, certs } = await seedEventAndCerts(
      'Happy Flow Event',
      '2026-12-21',
      [
        { name: 'Alice One', email: 'alice1@example.com', status: 'pending' },
        { name: 'Bob Two', email: 'bob2@example.com', status: 'pending' },
      ]
    );

    const pdfWorker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: flowPrefix,
      storageDir,
      concurrency: 2,
    });
    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: flowPrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 2,
      rateMax: 10,
      rateDurationMs: 1000,
    });

    try {
      await emailEvents.waitUntilReady();
      let sentCount = 0;
      const allSent = waitForEvent(emailEvents, 'completed', () => {
        sentCount += 1;
        return sentCount === 2;
      });

      await producer.enqueuePending(eventId);
      await allSent;

      const { rows } = await pool.query(
        'SELECT id, status, sent_at FROM certificates WHERE event_id = $1 ORDER BY id',
        [eventId]
      );
      expect(rows.every((r) => r.status === 'sent' && r.sent_at !== null)).toBe(
        true
      );
      expect(mockDriver.sentMessages).toHaveLength(2);
      expect(mockDriver.sentMessages.map((m) => m.messageId).sort()).toEqual(
        certs.map((c) => `<cert-${c.id}@certqueue.local>`).sort()
      );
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

  it('failed PDF parent stays failed, sends no email, and does not invoke email handler', async () => {
    const failPrefix = `${basePrefix}_failparent`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: failPrefix,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const mockDriver = createMockEmailDriver();

    const { eventId, certs } = await seedEventAndCerts(
      'FailParent Email Event',
      '2026-12-22',
      [{ name: 'Bad 🚀', email: 'noemail@example.com', status: 'pending' }]
    );

    const pdfWorker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: failPrefix,
      storageDir,
      concurrency: 1,
    });
    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: failPrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 1,
      rateMax: 10,
      rateDurationMs: 1000,
    });

    try {
      const failedEmail = waitForEvent(
        emailWorker,
        'failed',
        (job) => job?.id === emailJobId(certs[0].id)
      );
      await producer.enqueuePending(eventId);
      await failedEmail;

      const {
        rows: [row],
      } = await pool.query(
        'SELECT status, error FROM certificates WHERE id = $1',
        [certs[0].id]
      );
      expect(row.status).toBe('failed');
      expect(mockDriver.sentMessages).toHaveLength(0);
    } finally {
      await emailWorker.close();
      await pdfWorker.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('treats sent and failed as no-ops, rejects early pending/queued/generating, and re-sends from sending', async () => {
    const mockDriver = createMockEmailDriver();
    const { eventId, certs } = await seedEventAndCerts(
      'Status Guard Event',
      '2026-12-23',
      [
        { name: 'Sent User', email: 'sent@example.com', status: 'sent' },
        { name: 'Failed User', email: 'failed@example.com', status: 'failed' },
        { name: 'Pending User', email: 'pend@example.com', status: 'pending' },
        { name: 'Queued User', email: 'queued@example.com', status: 'queued' },
        { name: 'Gen User', email: 'gen@example.com', status: 'generating' },
        { name: 'Sending User', email: 'sending@example.com', status: 'sending' },
      ]
    );

    // sent & failed -> no-ops
    expect(
      await processEmailJob(certs[0].id, {
        pool,
        storageDir,
        emailDriver: mockDriver,
      })
    ).toEqual({ skipped: true, status: 'sent' });
    expect(
      await processEmailJob(certs[1].id, {
        pool,
        storageDir,
        emailDriver: mockDriver,
      })
    ).toEqual({ skipped: true, status: 'failed' });

    // pending, queued, generating -> retryable error, row unchanged
    for (const cert of [certs[2], certs[3], certs[4]]) {
      await expect(
        processEmailJob(cert.id, { pool, storageDir, emailDriver: mockDriver })
      ).rejects.toThrow('Certificate PDF not ready yet');
      const {
        rows: [after],
      } = await pool.query('SELECT status FROM certificates WHERE id = $1', [
        cert.id,
      ]);
      expect(after.status).toBe(cert.status);
    }

    // re-run from 'sending' -> sends again (at-least-once)
    await createValidPdfForCert(
      eventId,
      certs[5].id,
      certs[5].name,
      'Status Guard Event'
    );
    await processEmailJob(certs[5].id, {
      pool,
      storageDir,
      emailDriver: mockDriver,
    });
    expect(mockDriver.sentMessages).toHaveLength(1);
    expect(mockDriver.sentMessages[0].to).toBe('sending@example.com');
  });

  it('handles transient failure then success on retry via real Worker', async () => {
    const retryPrefix = `${basePrefix}_retry`;
    const conn = getBullMQConnectionOptions(config.redisUrl);
    const emailQueue = new Queue(EMAIL_QUEUE, {
      connection: conn,
      prefix: retryPrefix,
    });
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: conn,
      prefix: retryPrefix,
    });
    const mockDriver = createMockEmailDriver();
    mockDriver.setRecipientBehavior('retry@example.com', 'transient_once');

    const { eventId, certs } = await seedEventAndCerts(
      'Retry Email Event',
      '2026-12-24',
      [{ name: 'Retry User', email: 'retry@example.com', status: 'generated' }]
    );
    await createValidPdfForCert(
      eventId,
      certs[0].id,
      'Retry User',
      'Retry Email Event'
    );

    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: retryPrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 1,
      rateMax: 10,
      rateDurationMs: 1000,
    });

    let statusAfterAttempt1 = null;
    emailWorker.once('failed', async () => {
      const { rows } = await pool.query(
        'SELECT status FROM certificates WHERE id = $1',
        [certs[0].id]
      );
      statusAfterAttempt1 = rows[0]?.status;
    });

    try {
      await emailEvents.waitUntilReady();
      const completed = waitForEvent(
        emailEvents,
        'completed',
        ({ jobId }) => jobId === emailJobId(certs[0].id)
      );

      await emailQueue.add(
        EMAIL_JOB_NAME,
        { certificateId: certs[0].id },
        {
          jobId: emailJobId(certs[0].id),
          attempts: 2,
          backoff: { type: 'fixed', delay: 50 },
        }
      );

      await completed;
      expect(statusAfterAttempt1).toBe('sending');

      const {
        rows: [finalRow],
      } = await pool.query('SELECT status FROM certificates WHERE id = $1', [
        certs[0].id,
      ]);
      expect(finalRow.status).toBe('sent');
      expect(mockDriver.sentMessages).toHaveLength(1);
    } finally {
      await emailWorker.close();
      await emailEvents.close();
      await emailQueue.obliterate({ force: true });
      await emailQueue.close();
    }
  }, 20000);

  it('permanent 5xx sets fixed error without leaking recipient email in DB or logs', async () => {
    const mockDriver = createMockEmailDriver();
    const secretRecipient = 'private-student@college.edu';
    mockDriver.setRecipientBehavior(secretRecipient, 'permanent');

    const { eventId, certs } = await seedEventAndCerts(
      'Permanent 5xx Event',
      '2026-12-25',
      [{ name: 'Student', email: secretRecipient, status: 'generated' }]
    );
    await createValidPdfForCert(
      eventId,
      certs[0].id,
      'Student',
      'Permanent 5xx Event'
    );

    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});

    try {
      await expect(
        processEmailJob(certs[0].id, {
          pool,
          storageDir,
          emailDriver: mockDriver,
        })
      ).rejects.toBeInstanceOf(UnrecoverableError);

      const {
        rows: [row],
      } = await pool.query(
        'SELECT status, error FROM certificates WHERE id = $1',
        [certs[0].id]
      );
      expect(row.status).toBe('failed');
      expect(row.error).toBe('Email delivery rejected');

      const allLogged = [
        ...errSpy.mock.calls.flat(),
        ...logSpy.mock.calls.flat(),
      ].join(' ');
      expect(allLogged).not.toContain(secretRecipient);
    } finally {
      errSpy.mockRestore();
      logSpy.mockRestore();
    }
  });

  it('missing or corrupt PDF fails permanently with Certificate PDF missing', async () => {
    const mockDriver = createMockEmailDriver();
    const { eventId, certs } = await seedEventAndCerts(
      'Missing PDF Event',
      '2026-12-26',
      [
        {
          name: 'No File',
          email: 'nofile@example.com',
          status: 'generated',
          pdf_path: '999/missing.pdf',
        },
        {
          name: 'Corrupt File',
          email: 'corrupt@example.com',
          status: 'generated',
        },
      ]
    );

    const corruptPath = path.join(storageDir, String(eventId), `${certs[1].id}.pdf`);
    await fs.mkdir(path.dirname(corruptPath), { recursive: true });
    await fs.writeFile(corruptPath, 'not-a-pdf');
    await pool.query('UPDATE certificates SET pdf_path = $2 WHERE id = $1', [
      certs[1].id,
      `${eventId}/${certs[1].id}.pdf`,
    ]);

    for (const cert of certs) {
      await expect(
        processEmailJob(cert.id, { pool, storageDir, emailDriver: mockDriver })
      ).rejects.toThrow('Certificate PDF missing');

      const {
        rows: [row],
      } = await pool.query(
        'SELECT status, error FROM certificates WHERE id = $1',
        [cert.id]
      );
      expect(row.status).toBe('failed');
      expect(row.error).toBe('Certificate PDF missing');
    }
  });

  it('strips newlines from subject and HTML-escapes name and event name', async () => {
    const mockDriver = createMockEmailDriver();
    const { eventId, certs } = await seedEventAndCerts(
      'Tech <Summit> & "2026"',
      '2026-12-27',
      [
        {
          name: 'Alice <script>alert(1)</script> & "Bob"',
          email: 'xss@example.com',
          status: 'generated',
        },
      ]
    );
    await createValidPdfForCert(
      eventId,
      certs[0].id,
      'Alice',
      'Tech Summit'
    );

    // Simulate a name with a newline/tab in DB
    await pool.query('UPDATE certificates SET name = $2 WHERE id = $1', [
      certs[0].id,
      'Alice\n<script>alert(1)</script> & "Bob"',
    ]);

    await processEmailJob(certs[0].id, {
      pool,
      storageDir,
      emailDriver: mockDriver,
    });

    expect(mockDriver.sentMessages).toHaveLength(1);
    const msg = mockDriver.sentMessages[0];
    expect(msg.subject).toBe('Your certificate for Tech <Summit> & "2026"');
    expect(msg.subject).not.toMatch(/[\r\n]/);
    expect(msg.html).toContain(
      'Alice &lt;script&gt;alert(1)&lt;/script&gt; &amp; &quot;Bob&quot;'
    );
    expect(msg.html).toContain('Tech &lt;Summit&gt; &amp; &quot;2026&quot;');
    expect(msg.html).not.toContain('<script>');
  });

  it('enforces BullMQ rate limiter across multiple email jobs', async () => {
    const ratePrefix = `${basePrefix}_rate`;
    const conn = getBullMQConnectionOptions(config.redisUrl);
    const emailQueue = new Queue(EMAIL_QUEUE, {
      connection: conn,
      prefix: ratePrefix,
    });
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: conn,
      prefix: ratePrefix,
    });
    const mockDriver = createMockEmailDriver();

    const { eventId, certs } = await seedEventAndCerts(
      'Rate Limit Event',
      '2026-12-28',
      [
        { name: 'R1', email: 'r1@example.com', status: 'generated' },
        { name: 'R2', email: 'r2@example.com', status: 'generated' },
        { name: 'R3', email: 'r3@example.com', status: 'generated' },
      ]
    );
    for (const cert of certs) {
      await createValidPdfForCert(eventId, cert.id, cert.name, 'Rate Limit Event');
    }

    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: ratePrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 3,
      rateMax: 1,
      rateDurationMs: 300,
    });

    try {
      await emailEvents.waitUntilReady();
      let completedCount = 0;
      const allDone = waitForEvent(emailEvents, 'completed', () => {
        completedCount += 1;
        return completedCount === 3;
      });

      const start = Date.now();
      for (const cert of certs) {
        await emailQueue.add(
          EMAIL_JOB_NAME,
          { certificateId: cert.id },
          { jobId: emailJobId(cert.id) }
        );
      }

      await allDone;
      const elapsedMs = Date.now() - start;
      expect(mockDriver.sentMessages).toHaveLength(3);
      // 3 jobs at 1 per 300ms must span at least ~500ms (2 intervals)
      expect(elapsedMs).toBeGreaterThanOrEqual(450);
    } finally {
      await emailWorker.close();
      await emailEvents.close();
      await emailQueue.obliterate({ force: true });
      await emailQueue.close();
    }
  }, 20000);

  it('rate-limited retries via Worker.RateLimitError do not consume attempts (attempts: 2, 5 rate-limits then sent)', async () => {
    const rlPrefix = `${basePrefix}_rl_backoff`;
    const conn = getBullMQConnectionOptions(config.redisUrl);
    const emailQueue = new Queue(EMAIL_QUEUE, {
      connection: conn,
      prefix: rlPrefix,
    });
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: conn,
      prefix: rlPrefix,
    });
    const mockDriver = createMockEmailDriver();
    mockDriver.setRecipientBehavior('rl@example.com', 'rate_limit', 5);

    const { eventId, certs } = await seedEventAndCerts(
      'RateLimit Backoff Event',
      '2026-12-29',
      [{ name: 'RL User', email: 'rl@example.com', status: 'generated' }]
    );
    await createValidPdfForCert(
      eventId,
      certs[0].id,
      'RL User',
      'RateLimit Backoff Event'
    );

    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: rlPrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 1,
      rateMax: 10,
      rateDurationMs: 1000,
      rateLimitBackoffMs: 50,
    });

    try {
      await emailEvents.waitUntilReady();
      const completed = waitForEvent(
        emailEvents,
        'completed',
        ({ jobId }) => jobId === emailJobId(certs[0].id)
      );

      await emailQueue.add(
        EMAIL_JOB_NAME,
        { certificateId: certs[0].id },
        {
          jobId: emailJobId(certs[0].id),
          attempts: 2,
          backoff: { type: 'fixed', delay: 20 },
        }
      );

      await completed;
      const finishedJob = await emailQueue.getJob(emailJobId(certs[0].id));
      // BullMQ v6.7.13 increments attemptsMade to 1 on completion; 5 rate-limits consumed 0 attempts.
      expect(finishedJob.attemptsMade).toBe(1);

      const {
        rows: [row],
      } = await pool.query(
        'SELECT status, sent_at, error FROM certificates WHERE id = $1',
        [certs[0].id]
      );
      expect(row.status).toBe('sent');
      expect(row.sent_at).not.toBeNull();
      expect(row.error).toBeNull();
      expect(mockDriver.sentMessages).toHaveLength(1);
    } finally {
      await emailWorker.close();
      await emailEvents.close();
      await emailQueue.obliterate({ force: true });
      await emailQueue.close();
    }
  }, 20000);

  it('genuine transient error consumes attempts and ends failed with Email delivery failed', async () => {
    const tfPrefix = `${basePrefix}_transfail`;
    const conn = getBullMQConnectionOptions(config.redisUrl);
    const emailQueue = new Queue(EMAIL_QUEUE, {
      connection: conn,
      prefix: tfPrefix,
    });
    const mockDriver = createMockEmailDriver();
    mockDriver.setRecipientBehavior('transfail@example.com', 'transient');

    const { eventId, certs } = await seedEventAndCerts(
      'Transient Fail Event',
      '2026-12-30',
      [{ name: 'TF User', email: 'transfail@example.com', status: 'generated' }]
    );
    await createValidPdfForCert(
      eventId,
      certs[0].id,
      'TF User',
      'Transient Fail Event'
    );

    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: tfPrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 1,
      rateMax: 10,
      rateDurationMs: 1000,
    });

    try {
      const failed = waitForEvent(
        emailWorker,
        'failed',
        (job) =>
          job?.id === emailJobId(certs[0].id) && job.attemptsMade >= 2
      );

      await emailQueue.add(
        EMAIL_JOB_NAME,
        { certificateId: certs[0].id },
        {
          jobId: emailJobId(certs[0].id),
          attempts: 2,
          backoff: { type: 'fixed', delay: 20 },
        }
      );

      await failed;
      const {
        rows: [row],
      } = await pool.query(
        'SELECT status, error FROM certificates WHERE id = $1',
        [certs[0].id]
      );
      expect(row.status).toBe('failed');
      expect(row.error).toBe('Email delivery failed');
    } finally {
      await emailWorker.close();
      await emailQueue.obliterate({ force: true });
      await emailQueue.close();
    }
  }, 20000);

  it('caps rate-limit deferrals per job so a poison job fails and does not starve queued jobs', async () => {
    const capPrefix = `${basePrefix}_cap`;
    const conn = getBullMQConnectionOptions(config.redisUrl);
    const emailQueue = new Queue(EMAIL_QUEUE, {
      connection: conn,
      prefix: capPrefix,
    });
    const emailEvents = new QueueEvents(EMAIL_QUEUE, {
      connection: conn,
      prefix: capPrefix,
    });
    const mockDriver = createMockEmailDriver();
    mockDriver.setRecipientBehavior('poison@example.com', 'rate_limit');

    const { eventId, certs } = await seedEventAndCerts(
      'Poison Cap Event',
      '2026-12-31',
      [
        { name: 'Poison User', email: 'poison@example.com', status: 'generated' },
        { name: 'Healthy User', email: 'healthy@example.com', status: 'generated' },
      ]
    );
    await createValidPdfForCert(eventId, certs[0].id, 'Poison User', 'Poison Cap Event');
    await createValidPdfForCert(eventId, certs[1].id, 'Healthy User', 'Poison Cap Event');

    const emailWorker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: capPrefix,
      storageDir,
      emailDriver: mockDriver,
      concurrency: 1,
      rateMax: 10,
      rateDurationMs: 1000,
      rateLimitBackoffMs: 50,
      maxRateLimitDeferrals: 3,
    });

    try {
      await emailEvents.waitUntilReady();
      const poisonFailed = waitForEvent(
        emailWorker,
        'failed',
        (job) => job?.id === emailJobId(certs[0].id) && job.attemptsMade >= 2
      );
      const healthyDone = waitForEvent(
        emailEvents,
        'completed',
        ({ jobId }) => jobId === emailJobId(certs[1].id)
      );

      await emailQueue.add(
        EMAIL_JOB_NAME,
        { certificateId: certs[0].id },
        {
          jobId: emailJobId(certs[0].id),
          attempts: 2,
          backoff: { type: 'fixed', delay: 20 },
        }
      );
      await emailQueue.add(
        EMAIL_JOB_NAME,
        { certificateId: certs[1].id },
        {
          jobId: emailJobId(certs[1].id),
          attempts: 2,
          backoff: { type: 'fixed', delay: 20 },
        }
      );

      await Promise.all([poisonFailed, healthyDone]);

      const { rows } = await pool.query(
        'SELECT id, status, error FROM certificates WHERE event_id = $1 ORDER BY id',
        [eventId]
      );
      expect(rows[0].status).toBe('failed');
      expect(rows[0].error).toBe('Email delivery failed');
      expect(rows[1].status).toBe('sent');
    } finally {
      await emailWorker.close();
      await emailEvents.close();
      await emailQueue.obliterate({ force: true });
      await emailQueue.close();
    }
  }, 20000);
});
