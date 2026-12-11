import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, it, expect, vi } from 'vitest';
import request from 'supertest';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { createRedisClient } from '../src/queue/redis.js';
import { createProducer } from '../src/queue/producer.js';
import { createApp } from '../src/app.js';
import {
  ensureWritableStorageDir,
  registerProcessHandlers,
} from '../src/utils/processHandlers.js';
import { computeMedian, summarizeBenchRuns } from '../src/scripts/bench.js';

describe('M8 Release Hardening Unit Tests', () => {
  it('parses and validates TRUST_PROXY values', () => {
    const base = {
      DATABASE_URL: 'postgres://u:p@127.0.0.1:5433/db',
      REDIS_URL: 'redis://127.0.0.1:6379',
    };

    expect(loadConfig({ ...base }).trustProxy).toBe(false);
    expect(loadConfig({ ...base, TRUST_PROXY: 'true' }).trustProxy).toBe(true);
    expect(loadConfig({ ...base, TRUST_PROXY: 'false' }).trustProxy).toBe(false);
    expect(loadConfig({ ...base, TRUST_PROXY: '1' }).trustProxy).toBe(1);
    expect(loadConfig({ ...base, TRUST_PROXY: '0' }).trustProxy).toBe(0);

    expect(() => loadConfig({ ...base, TRUST_PROXY: 'invalid' })).toThrow(
      /TRUST_PROXY/
    );
    expect(() => loadConfig({ ...base, TRUST_PROXY: '-1' })).toThrow(
      /TRUST_PROXY/
    );
  });

  it('registerProcessHandlers logs a safe message and calls exit(1) on unhandledRejection', () => {
    const listeners = {};
    const onSpy = vi
      .spyOn(process, 'on')
      .mockImplementation((event, handler) => {
        listeners[event] = handler;
        return process;
      });
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const exitSpy = vi.fn();

    try {
      registerProcessHandlers({ exit: exitSpy });
      expect(typeof listeners.unhandledRejection).toBe('function');
      expect(typeof listeners.uncaughtException).toBe('function');

      const secretErr = new Error('postgres://user:supersecret@db/app');
      secretErr.code = 'ECONNRESET';
      listeners.unhandledRejection(secretErr);

      expect(exitSpy).toHaveBeenCalledWith(1);
      const logged = errSpy.mock.calls.flat().map(String).join('\n');
      expect(logged).toContain('Unhandled rejection (Error, code=ECONNRESET)');
      expect(logged).not.toContain('supersecret');
    } finally {
      onSpy.mockRestore();
      errSpy.mockRestore();
    }
  });

  it('ensureWritableStorageDir succeeds on writable directory and fails clearly on uncreatable path', async () => {
    const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'certqueue-storage-'));
    try {
      const resolved = ensureWritableStorageDir(tempDir);
      expect(resolved).toBe(path.resolve(tempDir));
      const entries = await fs.readdir(tempDir);
      expect(entries).toEqual([]);

      const blockingFile = path.join(tempDir, 'not-a-dir');
      await fs.writeFile(blockingFile, 'x');
      const uncreatable = path.join(blockingFile, 'pdfs');

      expect(() => ensureWritableStorageDir(uncreatable)).toThrow(
        /STORAGE_DIR is not writable/
      );
      expect(() => ensureWritableStorageDir('')).toThrow(
        /STORAGE_DIR must be a non-empty/
      );
    } finally {
      await fs.rm(tempDir, { recursive: true, force: true });
    }
  });

  it('computeMedian and summarizeBenchRuns calculate medians accurately', () => {
    expect(computeMedian([30, 10, 20])).toBe(20);
    expect(computeMedian([10, 40, 20, 30])).toBe(25);
    expect(() => computeMedian([])).toThrow();

    const summary = summarizeBenchRuns([
      {
        ingest_s: 0.4,
        pdf_stage_s: 10,
        pdfs_per_sec: 200,
        total_s: 12,
        certs_per_sec: 166.7,
        peak_backlog: 1900,
        failures: 0,
      },
      {
        ingest_s: 0.3,
        pdf_stage_s: 8,
        pdfs_per_sec: 250,
        total_s: 10,
        certs_per_sec: 200,
        peak_backlog: 1800,
        failures: 0,
      },
      {
        ingest_s: 0.6,
        pdf_stage_s: 12,
        pdfs_per_sec: 166.7,
        total_s: 15,
        certs_per_sec: 133.3,
        peak_backlog: 2000,
        failures: 1,
      },
    ]);

    expect(summary).toEqual({
      ingest_s: 0.4,
      pdf_stage_s: 10,
      pdfs_per_sec: 200,
      total_s: 12,
      certs_per_sec: 166.7,
      peak_backlog: 1900,
      failures: 0,
    });
  });

  it('GET /admin/stats requires auth, returns 503 without producer, and returns pdf/email job counts with real producer', async () => {
    const config = loadConfig();
    const pool = createPool(config.databaseUrlTest);
    const redis = createRedisClient(config.redisUrl);
    const auth = { user: 'admin', pass: 'test-pass' };
    const authHeader = `Basic ${Buffer.from('admin:test-pass').toString('base64')}`;
    const prefix = `test_m8_stats_${Date.now()}`;
    const producer = createProducer({ pool, redisUrl: config.redisUrl, prefix });

    try {
      const noProducerApp = createApp({ pool, redis, auth });
      const unauth = await request(noProducerApp).get('/admin/stats');
      expect(unauth.status).toBe(401);

      const unavail = await request(noProducerApp)
        .get('/admin/stats')
        .set('Authorization', authHeader);
      expect(unavail.status).toBe(503);
      expect(unavail.body).toEqual({ error: 'Queue stats unavailable' });

      const app = createApp({ pool, redis, producer, auth });
      const res = await request(app)
        .get('/admin/stats')
        .set('Authorization', authHeader);
      expect(res.status).toBe(200);
      expect(res.headers['cache-control']).toBe('no-store');
      expect(res.body.pdf).toHaveProperty('waiting');
      expect(res.body.pdf).toHaveProperty('active');
      expect(res.body.email).toHaveProperty('waiting');
      expect(res.body.email).toHaveProperty('active');
    } finally {
      const { pdfQueue, emailQueue } = producer.getQueues();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
      await pool.end();
      await redis.quit();
    }
  });
});
