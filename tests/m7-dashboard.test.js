import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, it, expect, beforeAll, afterAll, afterEach, vi } from 'vitest';
import request from 'supertest';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import { createRedisClient } from '../src/queue/redis.js';
import { createProducer } from '../src/queue/producer.js';
import { createApp } from '../src/app.js';
import { createBasicAuth } from '../src/middleware/auth.js';
import { processPdfJob } from '../src/workers/pdfProcessor.js';
import { resolveSafePdfPath } from '../src/services/pathGuard.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PROJECT_ROOT = path.resolve(__dirname, '..');
const config = loadConfig();

if (!config.databaseUrlTest) {
  throw new Error('DATABASE_URL_TEST must be set to run tests.');
}

const TEST_AUTH = { user: 'admin', pass: 's3cr3t-test-pass' };
const AUTH_HEADER = `Basic ${Buffer.from(`${TEST_AUTH.user}:${TEST_AUTH.pass}`).toString('base64')}`;
const WRONG_AUTH_HEADER = `Basic ${Buffer.from(`${TEST_AUTH.user}:wrong-pass`).toString('base64')}`;

describe('M7 Path Guard unit tests', () => {
  it('resolveSafePdfPath rejects traversal, absolute, backslash, and empty paths and accepts valid relative paths', () => {
    const storageRoot = path.join(os.tmpdir(), 'certqueue-guard-root');

    expect(resolveSafePdfPath(storageRoot, '../x')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, 'nested/../../x.pdf')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, '..\\x.pdf')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, 'a\\..\\..\\b.pdf')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, '/etc/passwd')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, 'C:\\Windows\\system32\\x.pdf')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, '')).toBeNull();
    expect(resolveSafePdfPath(storageRoot, '   ')).toBeNull();

    const valid = resolveSafePdfPath(storageRoot, '2/6.pdf');
    expect(valid).toBe(path.resolve(storageRoot, '2/6.pdf'));
  });
});

describe('M7 Dashboard, Auth, CSRF, and Endpoints', () => {
  let pool;
  let redis;
  let producer;
  let storageDir;
  let app;
  const prefix = `test_m7_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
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
    storageDir = await fs.mkdtemp(path.join(os.tmpdir(), 'certqueue-m7-'));
    app = createApp({ pool, redis, producer, auth: TEST_AUTH, storageDir });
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
    if (producer) {
      const { pdfQueue, emailQueue } = producer.getQueues();
      await Promise.allSettled([
        pdfQueue.obliterate({ force: true }),
        emailQueue.obliterate({ force: true }),
      ]);
      await producer.close();
    }
    if (pool) {
      await pool.end();
    }
    if (redis) {
      await redis.quit();
    }
    if (storageDir) {
      await fs.rm(storageDir, { recursive: true, force: true });
    }
  });

  async function seedEvent(name, eventDate = '2026-12-10') {
    const {
      rows: [ev],
    } = await pool.query(
      'INSERT INTO events (name, event_date) VALUES ($1, $2) RETURNING id',
      [name, eventDate]
    );
    createdEventIds.push(ev.id);
    return ev.id;
  }

  it('keeps /health open and returns 401 with WWW-Authenticate on /events, /certificates, /admin/queues, and / without credentials', async () => {
    const health = await request(app).get('/health');
    expect(health.status).toBe(200);

    for (const url of ['/events', '/certificates/1/pdf', '/admin/queues', '/']) {
      const res = await request(app).get(url);
      expect(res.status).toBe(401);
      expect(res.headers['www-authenticate']).toMatch(/^Basic /);
    }
  });

  it('rejects wrong password with 401 and accepts valid Basic Auth credentials', async () => {
    const wrong = await request(app)
      .get('/events')
      .set('Authorization', WRONG_AUTH_HEADER);
    expect(wrong.status).toBe(401);

    const ok = await request(app)
      .get('/events')
      .set('Authorization', AUTH_HEADER);
    expect(ok.status).toBe(200);
  });

  it('refuses default changeme or empty password when NODE_ENV=production', () => {
    const baseEnv = {
      DATABASE_URL: config.databaseUrl,
      REDIS_URL: config.redisUrl,
      NODE_ENV: 'production',
      BASIC_AUTH_USER: 'admin',
    };

    expect(() =>
      loadConfig({ ...baseEnv, BASIC_AUTH_PASS: 'changeme' })
    ).toThrow(/BASIC_AUTH_PASS/);

    expect(() =>
      loadConfig({ ...baseEnv, BASIC_AUTH_PASS: '' })
    ).toThrow(/BASIC_AUTH_PASS/);

    const valid = loadConfig({ ...baseEnv, BASIC_AUTH_PASS: 'strong-pass-123' });
    expect(valid.basicAuthPass).toBe('strong-pass-123');
  });

  it('createApp fails closed without auth, allows explicit auth: false, and server.js never uses auth: false', async () => {
    expect(() => createApp({ pool, redis })).toThrow(/Basic auth/);

    const openApp = createApp({ pool, redis, auth: false });
    const res = await request(openApp).get('/events');
    expect(res.status).toBe(200);

    const serverSource = await fs.readFile(
      path.join(PROJECT_ROOT, 'src', 'server.js'),
      'utf8'
    );
    expect(serverSource).not.toMatch(/auth\s*:\s*false/);
  });

  it('throttles failed auth attempts per IP with 429 and Retry-After and resets after window', async () => {
    let fakeNow = 1000000;
    const throttledApp = createApp({
      pool,
      redis,
      auth: TEST_AUTH,
      authThrottleOptions: {
        maxFailures: 10,
        windowMs: 60000,
        now: () => fakeNow,
      },
    });

    // Successful auth does not count toward failure limit
    const okBefore = await request(throttledApp)
      .get('/events')
      .set('Authorization', AUTH_HEADER);
    expect(okBefore.status).toBe(200);

    for (let i = 0; i < 10; i++) {
      const fail = await request(throttledApp)
        .get('/events')
        .set('Authorization', WRONG_AUTH_HEADER);
      expect(fail.status).toBe(401);
    }

    const blocked = await request(throttledApp)
      .get('/events')
      .set('Authorization', WRONG_AUTH_HEADER);
    expect(blocked.status).toBe(429);
    expect(Number(blocked.headers['retry-after'])).toBeGreaterThan(0);

    // Advance past the 60s window
    fakeNow += 61000;
    const afterWindow = await request(throttledApp)
      .get('/events')
      .set('Authorization', AUTH_HEADER);
    expect(afterWindow.status).toBe(200);
  });

  it('evicts expired entries from failuresByIp when map exceeds 1000 entries', () => {
    let fakeNow = 1000;
    const failuresByIp = new Map();
    const middleware = createBasicAuth({
      user: TEST_AUTH.user,
      pass: TEST_AUTH.pass,
      windowMs: 60000,
      failuresByIp,
      now: () => fakeNow,
    });

    const makeRes = () => ({
      headers: {},
      statusCode: 200,
      setHeader(k, v) {
        this.headers[k] = v;
      },
      status(code) {
        this.statusCode = code;
        return this;
      },
      json() {
        return this;
      },
    });

    for (let i = 0; i < 1001; i++) {
      middleware(
        { ip: `10.0.${Math.floor(i / 255)}.${i % 255}`, get: () => WRONG_AUTH_HEADER },
        makeRes(),
        () => {}
      );
    }
    expect(failuresByIp.size).toBe(1001);

    // Advance past window and send one more request to trigger lazy eviction
    fakeNow += 61000;
    middleware(
      { ip: '192.168.1.50', get: () => WRONG_AUTH_HEADER },
      makeRes(),
      () => {}
    );
    expect(failuresByIp.size).toBe(1);
    expect(failuresByIp.has('192.168.1.50')).toBe(true);
  });

  it('requires X-CertQueue-Client: 1 on POST (403 otherwise) and returns 401 before 403 when unauthenticated', async () => {
    const unauthedPost = await request(app)
      .post('/events')
      .send({ name: 'Unauth Event', event_date: '2026-12-10' });
    expect(unauthedPost.status).toBe(401);

    const unauthedMalformed = await request(app)
      .post('/events')
      .set('Content-Type', 'application/json')
      .send('{bad json');
    expect(unauthedMalformed.status).toBe(401);

    const missingHeader = await request(app)
      .post('/events')
      .set('Authorization', AUTH_HEADER)
      .send({ name: 'No CSRF Header', event_date: '2026-12-10' });
    expect(missingHeader.status).toBe(403);
    expect(missingHeader.body.error).toMatch(/X-CertQueue-Client/);

    const validPost = await request(app)
      .post('/events')
      .set('Authorization', AUTH_HEADER)
      .set('X-CertQueue-Client', '1')
      .send({ name: 'Valid CSRF Event', event_date: '2026-12-10' });
    expect(validPost.status).toBe(201);
    createdEventIds.push(validPost.body.id);
  });

  it('GET /events lists events newest first with total and status counts', async () => {
    const id1 = await seedEvent('Older Event', '2026-12-01');
    const id2 = await seedEvent('Newer Event', '2026-12-02');

    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status)
       VALUES
         ($1, 'Alice', 'alice@example.test', 'sent'),
         ($1, 'Bob', 'bob@example.test', 'failed'),
         ($2, 'Cara', 'cara@example.test', 'queued')`,
      [id1, id2]
    );

    const res = await request(app)
      .get('/events')
      .set('Authorization', AUTH_HEADER);
    expect(res.status).toBe(200);

    const foundNewer = res.body.events.find((e) => e.id === id2);
    const foundOlder = res.body.events.find((e) => e.id === id1);
    expect(foundNewer).toBeDefined();
    expect(foundOlder).toBeDefined();
    expect(res.body.events.indexOf(foundNewer)).toBeLessThan(
      res.body.events.indexOf(foundOlder)
    );
    expect(foundOlder.total).toBe(2);
    expect(foundOlder.counts.sent).toBe(1);
    expect(foundOlder.counts.failed).toBe(1);
    expect(foundNewer.total).toBe(1);
    expect(foundNewer.counts.queued).toBe(1);
  });

  it('GET /events/:id/failures paginates failed rows and enforces limit/offset bounds', async () => {
    const eventId = await seedEvent('Failures Page Event');
    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status, error)
       VALUES
         ($1, 'F1', 'f1@example.test', 'failed', 'Email delivery failed'),
         ($1, 'F2', 'f2@example.test', 'failed', 'Email delivery rejected'),
         ($1, 'F3', 'f3@example.test', 'failed', 'PDF generation failed'),
         ($1, 'S1', 's1@example.test', 'sent', NULL)`,
      [eventId]
    );

    const page1 = await request(app)
      .get(`/events/${eventId}/failures?limit=2&offset=0`)
      .set('Authorization', AUTH_HEADER);
    expect(page1.status).toBe(200);
    expect(page1.body.total).toBe(3);
    expect(page1.body.failures).toHaveLength(2);
    expect(page1.body.failures[0].email).toBe('f1@example.test');

    const page2 = await request(app)
      .get(`/events/${eventId}/failures?limit=2&offset=2`)
      .set('Authorization', AUTH_HEADER);
    expect(page2.status).toBe(200);
    expect(page2.body.failures).toHaveLength(1);
    expect(page2.body.failures[0].email).toBe('f3@example.test');

    const tooHighLimit = await request(app)
      .get(`/events/${eventId}/failures?limit=201`)
      .set('Authorization', AUTH_HEADER);
    expect(tooHighLimit.status).toBe(400);

    const badOffset = await request(app)
      .get(`/events/${eventId}/failures?offset=-1`)
      .set('Authorization', AUTH_HEADER);
    expect(badOffset.status).toBe(400);
  });

  it('GET /certificates/:id/pdf serves valid PDFs and returns 404 for missing, traversal, or corrupt files', async () => {
    const eventId = await seedEvent('PDF Download Event');
    const eventDir = path.join(storageDir, String(eventId));
    await fs.mkdir(eventDir, { recursive: true });

    const {
      rows: [validCert, missingFileCert, traversalCert, corruptCert],
    } = await pool.query(
      `INSERT INTO certificates (event_id, name, email, status, pdf_path)
       VALUES
         ($1, 'Valid', 'valid@example.test', 'generated', $2),
         ($1, 'Missing', 'missing@example.test', 'generated', $3),
         ($1, 'Traversal', 'trav@example.test', 'generated', '../secret.pdf'),
         ($1, 'Corrupt', 'corrupt@example.test', 'generated', $4)
       RETURNING id`,
      [eventId, `${eventId}/valid.pdf`, `${eventId}/nope.pdf`, `${eventId}/corrupt.pdf`]
    );

    await fs.writeFile(
      path.join(eventDir, 'valid.pdf'),
      '%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n'
    );
    await fs.writeFile(path.join(eventDir, 'corrupt.pdf'), 'not a real pdf');

    const ok = await request(app)
      .get(`/certificates/${validCert.id}/pdf`)
      .set('Authorization', AUTH_HEADER);
    expect(ok.status).toBe(200);
    expect(ok.headers['content-type']).toMatch(/application\/pdf/);
    expect(ok.headers['content-disposition']).toBe(
      `attachment; filename="certificate-${validCert.id}.pdf"`
    );
    expect(ok.headers['cache-control']).toBe('no-store');

    for (const id of [missingFileCert.id, traversalCert.id, corruptCert.id, 9999999]) {
      const res = await request(app)
        .get(`/certificates/${id}/pdf`)
        .set('Authorization', AUTH_HEADER);
      expect(res.status).toBe(404);
    }
  });

  it('mounts bull-board in read-only mode behind auth with /admin CSP override', async () => {
    const unauth = await request(app).get('/admin/queues');
    expect(unauth.status).toBe(401);

    const ui = await request(app)
      .get('/admin/queues')
      .set('Authorization', AUTH_HEADER);
    expect(ui.status).toBe(200);
    expect(ui.headers['content-security-policy']).toContain("'unsafe-inline'");

    // Read-only mode rejects/does not expose mutating bull-board API actions
    const mutate = await request(app)
      .put('/admin/queues/api/queues/pdf-generation/clean/completed')
      .set('Authorization', AUTH_HEADER)
      .set('X-CertQueue-Client', '1');
    expect([403, 404, 405]).toContain(mutate.status);
  });

  it('serves static UI only with auth, sets Cache-Control no-store on APIs, and never uses innerHTML in public/app.js', async () => {
    const unauthUi = await request(app).get('/');
    expect(unauthUi.status).toBe(401);

    const authedUi = await request(app)
      .get('/')
      .set('Authorization', AUTH_HEADER);
    expect(authedUi.status).toBe(200);
    expect(authedUi.headers['content-security-policy']).not.toContain(
      "'unsafe-inline'"
    );
    expect(authedUi.headers['x-content-type-options']).toBe('nosniff');
    expect(authedUi.headers['referrer-policy']).toBe('no-referrer');

    const eventId = await seedEvent('XSS & Cache Event');
    await pool.query(
      `INSERT INTO certificates (event_id, name, email, status, error)
       VALUES ($1, '<img src=x onerror=alert(1)>', 'xss@example.test', 'failed', 'PDF generation failed')`,
      [eventId]
    );

    const eventsRes = await request(app)
      .get('/events')
      .set('Authorization', AUTH_HEADER);
    expect(eventsRes.headers['cache-control']).toBe('no-store');

    const progRes = await request(app)
      .get(`/events/${eventId}/progress`)
      .set('Authorization', AUTH_HEADER);
    expect(progRes.headers['cache-control']).toBe('no-store');

    const failRes = await request(app)
      .get(`/events/${eventId}/failures`)
      .set('Authorization', AUTH_HEADER);
    expect(failRes.status).toBe(200);
    expect(failRes.body.failures[0].name).toBe('<img src=x onerror=alert(1)>');

    const appJs = await fs.readFile(
      path.join(PROJECT_ROOT, 'public', 'app.js'),
      'utf8'
    );
    expect(appJs).not.toMatch(/innerHTML|outerHTML|insertAdjacentHTML/);
  });

  it('PDF processor logs only safe messages with no stack trace or participant name on failure', async () => {
    const eventId = await seedEvent('Safe Log Event');
    const {
      rows: [cert],
    } = await pool.query(
      `INSERT INTO certificates (event_id, name, email, status)
       VALUES ($1, 'Secret Participant Name', 'secret@example.test', 'queued')
       RETURNING id`,
      [eventId]
    );

    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});

    try {
      await expect(
        processPdfJob(cert.id, {
          pool,
          storageDir,
          generatePdf: async () => {
            throw new Error('Crash for Secret Participant Name <secret@example.test>');
          },
        })
      ).rejects.toThrow();

      const allOutput = [...errSpy.mock.calls, ...logSpy.mock.calls]
        .flat()
        .map(String)
        .join('\n');

      expect(allOutput).toContain(
        `PDF job failed for certificate ${cert.id} (event ${eventId}): PDF generation failed`
      );
      expect(allOutput).not.toContain('Secret Participant Name');
      expect(allOutput).not.toContain('secret@example.test');
      expect(allOutput).not.toContain('at generatePdf');
    } finally {
      errSpy.mockRestore();
      logSpy.mockRestore();
    }
  });
});
