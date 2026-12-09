import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { FlowProducer, Queue, QueueEvents, UnrecoverableError, Worker } from 'bullmq';
import { extractText } from 'unpdf';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import { createProducer } from '../src/queue/producer.js';
import {
  EMAIL_JOB_NAME,
  EMAIL_QUEUE,
  PDF_JOB_NAME,
  PDF_QUEUE,
  emailJobId,
  pdfJobId,
} from '../src/queue/constants.js';
import { getBullMQConnectionOptions } from '../src/queue/redis.js';
import {
  generateCertificatePdf,
  isValidPdfFile,
  resolveCertificatePaths,
} from '../src/services/pdfGenerator.js';
import { processPdfJob } from '../src/workers/pdfProcessor.js';
import { startPdfWorker } from '../src/workers/pdfWorker.js';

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

describe('M4 PDF Worker', () => {
  let pool;
  let storageDir;
  const createdEventIds = [];
  const basePrefix = `test_m4_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;

  beforeAll(async () => {
    await runMigrations(config.databaseUrlTest);
    pool = createPool(config.databaseUrlTest);
    storageDir = await fs.mkdtemp(path.join(os.tmpdir(), 'certqueue-m4-'));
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
        'INSERT INTO certificates (event_id, name, email, status) VALUES ($1, $2, $3, $4) RETURNING id, event_id, name, email, status',
        [ev.id, p.name, p.email, p.status || 'queued']
      );
      certs.push(cert);
    }
    return { eventId: ev.id, certs };
  }

  it('generates a valid 1-page PDF with relative forward-slash pdf_path and extracted text', async () => {
    const { eventId, certs } = await seedEventAndCerts(
      'Winter Code Camp 2026',
      '2026-12-09',
      [{ name: 'Asha Rao', email: 'asha@example.com' }]
    );
    const cert = certs[0];

    const res = await processPdfJob(cert.id, { pool, storageDir });
    expect(res).toEqual({
      skipped: false,
      reused: false,
      pdfPath: `${eventId}/${cert.id}.pdf`,
    });

    const {
      rows: [updated],
    } = await pool.query(
      'SELECT status, pdf_path, error FROM certificates WHERE id = $1',
      [cert.id]
    );
    expect(updated.status).toBe('generated');
    expect(updated.pdf_path).toBe(`${eventId}/${cert.id}.pdf`);
    expect(updated.pdf_path).not.toContain('\\');
    expect(updated.error).toBeNull();

    const absPath = path.join(storageDir, String(eventId), `${cert.id}.pdf`);
    const buf = await fs.readFile(absPath);
    expect(buf.subarray(0, 5).toString('ascii')).toBe('%PDF-');
    expect(buf.toString('ascii').trimEnd().endsWith('%%EOF')).toBe(true);

    const extracted = await extractText(new Uint8Array(buf), {
      mergePages: true,
    });
    expect(extracted.totalPages).toBe(1);
    expect(extracted.text).toContain('Asha Rao');
    expect(extracted.text).toContain('Winter Code Camp 2026');
    expect(extracted.text).toContain('9 December 2026');
    expect(extracted.text).toContain(`CQ-${eventId}-${cert.id}`);
  });

  it('reuses valid existing PDF (including trailing whitespace) and regenerates corrupt ones', async () => {
    const { eventId, certs } = await seedEventAndCerts(
      'Reuse Event',
      '2026-12-10',
      [{ name: 'Vikram Kumar', email: 'vikram@example.com' }]
    );
    const cert = certs[0];
    const absPath = path.join(storageDir, String(eventId), `${cert.id}.pdf`);

    await processPdfJob(cert.id, { pool, storageDir });
    // Append trailing whitespace to verify validity check ignores it
    await fs.appendFile(absPath, '\r\n  \n');
    expect(await isValidPdfFile(absPath)).toBe(true);
    const stat1 = await fs.stat(absPath);

    // Re-run on 'generating' (e.g. stalled/retried) -> reuses file
    await pool.query("UPDATE certificates SET status = 'generating' WHERE id = $1", [
      cert.id,
    ]);
    const second = await processPdfJob(cert.id, { pool, storageDir });
    expect(second.reused).toBe(true);
    const stat2 = await fs.stat(absPath);
    expect(stat2.mtimeMs).toBe(stat1.mtimeMs);

    // Corrupt the file -> regenerated
    await fs.writeFile(absPath, '%PDF-1.4\ncorrupted-no-eof');
    expect(await isValidPdfFile(absPath)).toBe(false);
    await pool.query("UPDATE certificates SET status = 'generating' WHERE id = $1", [
      cert.id,
    ]);
    const third = await processPdfJob(cert.id, { pool, storageDir });
    expect(third.reused).toBe(false);
    expect(await isValidPdfFile(absPath)).toBe(true);
  });

  it('treats sent, failed, and generated rows as no-ops and throws UnrecoverableError for missing row', async () => {
    const { certs } = await seedEventAndCerts('No-Op Event', '2026-12-11', [
      { name: 'Sent User', email: 'sent@example.com', status: 'sent' },
      { name: 'Failed User', email: 'failed@example.com', status: 'failed' },
      { name: 'Gen User', email: 'gen@example.com', status: 'generated' },
    ]);

    for (const cert of certs) {
      const res = await processPdfJob(cert.id, { pool, storageDir });
      expect(res).toEqual({ skipped: true, status: cert.status });
    }

    await expect(
      processPdfJob(99999999, { pool, storageDir })
    ).rejects.toBeInstanceOf(UnrecoverableError);
  });

  it('fits a 100-character name on 1 page without truncation', async () => {
    const longName = 'A'.repeat(100);
    const { eventId, certs } = await seedEventAndCerts(
      'Long Name Event',
      '2026-12-12',
      [{ name: longName, email: 'long@example.com' }]
    );
    const cert = certs[0];

    await processPdfJob(cert.id, { pool, storageDir });
    const buf = await fs.readFile(
      path.join(storageDir, String(eventId), `${cert.id}.pdf`)
    );
    const extracted = await extractText(new Uint8Array(buf), {
      mergePages: true,
    });
    expect(extracted.totalPages).toBe(1);
    expect(extracted.text).toContain(longName);
  });

  it('fails permanently on unsupported characters and never stores raw PII errors', async () => {
    const { certs } = await seedEventAndCerts('Error Event', '2026-12-13', [
      { name: 'Aarav 🚀', email: 'emoji@example.com', status: 'queued' },
      { name: 'Normal Name', email: 'pii-err@example.com', status: 'queued' },
    ]);

    // Unsupported character -> UnrecoverableError + status 'failed'
    await expect(
      processPdfJob(certs[0].id, { pool, storageDir })
    ).rejects.toThrow('Name contains characters the certificate font cannot render');

    const {
      rows: [row0],
    } = await pool.query('SELECT status, error FROM certificates WHERE id = $1', [
      certs[0].id,
    ]);
    expect(row0.status).toBe('failed');
    expect(row0.error).toBe(
      'Name contains characters the certificate font cannot render'
    );

    // Raw error containing email/path -> stored as generic 'PDF generation failed'
    await expect(
      processPdfJob(certs[1].id, {
        pool,
        storageDir,
        generatePdf: async () => {
          throw new Error('Disk error for pii-err@example.com at C:\\secret\\file');
        },
      })
    ).rejects.toThrow('Disk error');

    const {
      rows: [row1],
    } = await pool.query('SELECT status, error FROM certificates WHERE id = $1', [
      certs[1].id,
    ]);
    expect(row1.status).toBe('failed');
    expect(row1.error).toBe('PDF generation failed');
    expect(row1.error).not.toContain('pii-err@example.com');
  });

  it('leaves no temp files, handles concurrent runs safely, and blocks path traversal', async () => {
    expect(() => resolveCertificatePaths(storageDir, '../evil', 1)).toThrow(
      UnrecoverableError
    );
    expect(() => resolveCertificatePaths(storageDir, 1, 0)).toThrow(
      UnrecoverableError
    );

    const { eventId, certs } = await seedEventAndCerts(
      'Concurrent PDF Event',
      '2026-12-14',
      [
        { name: 'Race User', email: 'race@example.com', status: 'queued' },
        { name: 'Fail Tmp', email: 'failtmp@example.com', status: 'queued' },
      ]
    );

    // Two simultaneous runs for the same certificate
    const [r1, r2] = await Promise.all([
      processPdfJob(certs[0].id, { pool, storageDir }),
      processPdfJob(certs[0].id, { pool, storageDir }),
    ]);
    expect([r1.skipped, r2.skipped]).toContain(false);

    const eventDir = path.join(storageDir, String(eventId));
    const filesAfterSuccess = await fs.readdir(eventDir);
    expect(filesAfterSuccess).toEqual([`${certs[0].id}.pdf`]);
    expect(await isValidPdfFile(path.join(eventDir, `${certs[0].id}.pdf`))).toBe(
      true
    );

    // Failure during rename leaves no temp files in eventDir
    const blockerDir = path.join(eventDir, `${certs[1].id}.pdf`);
    await fs.mkdir(blockerDir, { recursive: true });
    await expect(
      processPdfJob(certs[1].id, { pool, storageDir })
    ).rejects.toThrow();

    const filesAfterFail = await fs.readdir(eventDir);
    expect(filesAfterFail.some((f) => f.includes('.tmp.'))).toBe(false);
    await fs.rm(blockerDir, { recursive: true, force: true });
  });

  it('handles real BullMQ retries (attempts: 2): leaves generating after attempt 1, then generated or failed', async () => {
    const retryPrefix = `${basePrefix}_retry`;
    const conn = getBullMQConnectionOptions(config.redisUrl);
    const flow = new FlowProducer({ connection: conn, prefix: retryPrefix });
    const pdfQueue = new Queue(PDF_QUEUE, { connection: conn, prefix: retryPrefix });
    const emailQueue = new Queue(EMAIL_QUEUE, {
      connection: conn,
      prefix: retryPrefix,
    });
    const pdfEvents = new QueueEvents(PDF_QUEUE, {
      connection: conn,
      prefix: retryPrefix,
    });

    const { certs } = await seedEventAndCerts('Retry Event', '2026-12-15', [
      { name: 'Retry Pass', email: 'retrypass@example.com', status: 'queued' },
      { name: 'Retry Fail', email: 'retryfail@example.com', status: 'queued' },
    ]);

    const callsPerCert = new Map();
    let statusAfterAttempt1 = null;

    const worker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: retryPrefix,
      storageDir,
      concurrency: 1,
      generatePdf: async (args) => {
        const isPassCert = args.name === 'Retry Pass';
        const count = (callsPerCert.get(args.name) || 0) + 1;
        callsPerCert.set(args.name, count);

        if (isPassCert && count === 1) {
          throw new Error('Transient error on attempt 1');
        }
        if (!isPassCert) {
          throw new Error('Persistent error on both attempts');
        }
        return generateCertificatePdf(args);
      },
    });

    try {
      await pdfEvents.waitUntilReady();

      // Case A: fails attempt 1, succeeds attempt 2
      const donePromiseA = waitForEvent(
        pdfEvents,
        'completed',
        ({ jobId }) => jobId === pdfJobId(certs[0].id)
      );
      worker.once('failed', async (job) => {
        if (job?.id === pdfJobId(certs[0].id)) {
          const { rows } = await pool.query(
            'SELECT status FROM certificates WHERE id = $1',
            [certs[0].id]
          );
          statusAfterAttempt1 = rows[0]?.status;
        }
      });

      await flow.add({
        name: EMAIL_JOB_NAME,
        queueName: EMAIL_QUEUE,
        data: { certificateId: certs[0].id },
        opts: { jobId: emailJobId(certs[0].id) },
        children: [
          {
            name: PDF_JOB_NAME,
            queueName: PDF_QUEUE,
            data: { certificateId: certs[0].id },
            opts: {
              jobId: pdfJobId(certs[0].id),
              attempts: 2,
              failParentOnFailure: true,
            },
          },
        ],
      });

      await donePromiseA;
      expect(statusAfterAttempt1).toBe('generating');

      const {
        rows: [afterA],
      } = await pool.query(
        'SELECT status FROM certificates WHERE id = $1',
        [certs[0].id]
      );
      expect(afterA.status).toBe('generated');

      // Case B: fails both attempts -> status 'failed'
      const failPromiseB = waitForEvent(
        worker,
        'failed',
        (job) => job?.id === pdfJobId(certs[1].id) && job.attemptsMade >= 2
      );

      await flow.add({
        name: EMAIL_JOB_NAME,
        queueName: EMAIL_QUEUE,
        data: { certificateId: certs[1].id },
        opts: { jobId: emailJobId(certs[1].id) },
        children: [
          {
            name: PDF_JOB_NAME,
            queueName: PDF_QUEUE,
            data: { certificateId: certs[1].id },
            opts: {
              jobId: pdfJobId(certs[1].id),
              attempts: 2,
              failParentOnFailure: true,
            },
          },
        ],
      });

      await failPromiseB;
      const {
        rows: [afterB],
      } = await pool.query(
        'SELECT status, error FROM certificates WHERE id = $1',
        [certs[1].id]
      );
      expect(afterB.status).toBe('failed');
      expect(afterB.error).toBe('PDF generation failed');
    } finally {
      await worker.close();
      await pdfEvents.close();
      await flow.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await Promise.allSettled([pdfQueue.close(), emailQueue.close()]);
    }
  }, 20000);

  it('real Worker processes 3 enqueued certificates and moves email parents to waiting', async () => {
    const intPrefix = `${basePrefix}_int1`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: intPrefix,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const pdfEvents = new QueueEvents(PDF_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: intPrefix,
    });

    const { eventId, certs } = await seedEventAndCerts(
      'Integration Event',
      '2026-12-16',
      [
        { name: 'Int One', email: 'int1@example.com', status: 'pending' },
        { name: 'Int Two', email: 'int2@example.com', status: 'pending' },
        { name: 'Int Three', email: 'int3@example.com', status: 'pending' },
      ]
    );

    const worker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: intPrefix,
      storageDir,
      concurrency: 2,
    });

    try {
      await pdfEvents.waitUntilReady();
      let completedCount = 0;
      const allDone = waitForEvent(pdfEvents, 'completed', () => {
        completedCount += 1;
        return completedCount === 3;
      });

      const enq = await producer.enqueuePending(eventId);
      expect(enq).toEqual({ enqueued: 3, enqueue_failed: false });

      await allDone;

      for (const cert of certs) {
        const absPath = path.join(storageDir, String(eventId), `${cert.id}.pdf`);
        expect(await isValidPdfFile(absPath)).toBe(true);

        const {
          rows: [row],
        } = await pool.query(
          'SELECT status, pdf_path FROM certificates WHERE id = $1',
          [cert.id]
        );
        expect(row.status).toBe('generated');
        expect(row.pdf_path).toBe(`${eventId}/${cert.id}.pdf`);

        const emailJob = await emailQueue.getJob(emailJobId(cert.id));
        expect(await emailJob.getState()).toBe('waiting');
      }
    } finally {
      await worker.close();
      await pdfEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);

  it('real Worker fails parent email job via failParentOnFailure without affecting other certificates', async () => {
    const failPrefix = `${basePrefix}_int2`;
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: failPrefix,
    });
    const { pdfQueue, emailQueue } = producer.getQueues();
    const pdfEvents = new QueueEvents(PDF_QUEUE, {
      connection: getBullMQConnectionOptions(config.redisUrl),
      prefix: failPrefix,
    });

    const { eventId, certs } = await seedEventAndCerts(
      'FailParent Event',
      '2026-12-17',
      [
        { name: 'Valid A', email: 'valida@example.com', status: 'pending' },
        { name: 'Bad Emoji 🚀', email: 'bad@example.com', status: 'pending' },
        { name: 'Valid B', email: 'validb@example.com', status: 'pending' },
      ]
    );

    const worker = startPdfWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: failPrefix,
      storageDir,
      concurrency: 2,
    });

    const ranEmailIds = [];
    const emailWorker = new Worker(
      EMAIL_QUEUE,
      async (job) => {
        ranEmailIds.push(job.data.certificateId);
        return 'ok';
      },
      { connection: getBullMQConnectionOptions(config.redisUrl), prefix: failPrefix }
    );

    try {
      await pdfEvents.waitUntilReady();
      let completedCount = 0;
      const done2 = waitForEvent(pdfEvents, 'completed', () => {
        completedCount += 1;
        return completedCount === 2;
      });
      const emailDone2 = waitForEvent(emailWorker, 'completed', () => {
        return ranEmailIds.length === 2;
      });
      const emailFailed1 = waitForEvent(
        emailWorker,
        'failed',
        (job) => job?.id === emailJobId(certs[1].id)
      );

      await producer.enqueuePending(eventId);
      await Promise.all([done2, emailDone2, emailFailed1]);

      const { rows } = await pool.query(
        'SELECT id, status, error FROM certificates WHERE event_id = $1 ORDER BY id',
        [eventId]
      );
      expect(rows[0].status).toBe('generated');
      expect(rows[1].status).toBe('failed');
      expect(rows[1].error).toBe(
        'Name contains characters the certificate font cannot render'
      );
      expect(rows[2].status).toBe('generated');

      const failedEmailJob = await emailQueue.getJob(emailJobId(certs[1].id));
      expect(await failedEmailJob.getState()).toBe('failed');
      expect(ranEmailIds).not.toContain(certs[1].id);
      expect(ranEmailIds.sort((a, b) => a - b)).toEqual([certs[0].id, certs[2].id]);
    } finally {
      await worker.close();
      await emailWorker.close();
      await pdfEvents.close();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
  }, 20000);
});
