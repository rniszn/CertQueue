import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import request from 'supertest';
import { loadConfig } from '../src/config/env.js';
import { createPool } from '../src/db/pool.js';
import { runMigrations } from '../src/db/migrate.js';
import { createRedisClient } from '../src/queue/redis.js';
import { createApp } from '../src/app.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES_DIR = path.join(__dirname, 'fixtures');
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

describe('M2 Upload & Events API (integration)', () => {
  let pool;
  let redis;
  let app;
  const createdEventIds = [];

  beforeAll(async () => {
    await runMigrations(config.databaseUrlTest);
    pool = createPool(config.databaseUrlTest);
    redis = createRedisClient(config.redisUrl);
    app = createApp({ pool, redis, auth: TEST_AUTH });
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

  it('POST /events validates input, returns 201, and preserves YYYY-MM-DD without timezone shift', async () => {
    const badDate = await authed(app)
      .post('/events')
      .send({ name: 'Bad Date', event_date: '2026-02-30' });
    expect(badDate.status).toBe(400);

    const longName = await authed(app)
      .post('/events')
      .send({ name: 'X'.repeat(121), event_date: '2026-12-31' });
    expect(longName.status).toBe(400);

    const res = await authed(app)
      .post('/events')
      .send({ name: '  New Year Eve Gala  ', event_date: '2026-12-31' });

    expect(res.status).toBe(201);
    expect(res.body.name).toBe('New Year Eve Gala');
    expect(res.body.event_date).toBe('2026-12-31');
    createdEventIds.push(res.body.id);

    const {
      rows: [stored],
    } = await pool.query('SELECT event_date FROM events WHERE id = $1', [
      res.body.id,
    ]);
    expect(stored.event_date).toBe('2026-12-31');
  });

  it('POST /events enforces 10kb JSON body limit with 413 and malformed JSON with 400', async () => {
    const tooLarge = await authed(app)
      .post('/events')
      .send({ name: 'A'.repeat(12 * 1024), event_date: '2026-12-31' });
    expect(tooLarge.status).toBe(413);
    expect(tooLarge.body).toHaveProperty('error');

    const malformed = await authed(app)
      .post('/events')
      .set('Content-Type', 'application/json')
      .send('{"name": "Broken"');
    expect(malformed.status).toBe(400);
    expect(malformed.body).toEqual({ error: 'Invalid JSON request body' });
  });

  it('returns JSON 404 for unknown routes', async () => {
    const res = await authed(app).get('/unknown-route');
    expect(res.status).toBe(404);
    expect(res.body).toEqual({ error: 'Not found' });
  });

  it('POST /events/:id/upload handles mixed CSV and re-upload skipping', async () => {
    const eventRes = await authed(app)
      .post('/events')
      .send({ name: 'Hackathon 2026', event_date: '2026-10-10' });
    const eventId = eventRes.body.id;
    createdEventIds.push(eventId);

    const fixturePath = path.join(FIXTURES_DIR, 'mixed-participants.csv');

    const first = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', fixturePath);

    expect(first.status).toBe(200);
    expect(first.body).toMatchObject({
      event_id: eventId,
      total_rows: 6,
      accepted: 2,
      skipped_existing: 0,
      rejected: [
        { row: 3, email: 'missing-name@example.com', reason: 'Name is required' },
        { row: 4, email: 'not-an-email', reason: 'Invalid email format' },
        { row: 5, email: 'asha@example.com', reason: 'Duplicate email in CSV' },
        { row: 6, email: '', reason: 'Row has too few columns' },
      ],
    });

    const second = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', fixturePath);

    expect(second.status).toBe(200);
    expect(second.body.accepted).toBe(0);
    expect(second.body.skipped_existing).toBe(2);
    expect(second.body.rejected).toHaveLength(4);
  });

  it('handles BOM, CRLF, quoted commas, and multiline quoted row numbers', async () => {
    const eventRes = await authed(app)
      .post('/events')
      .send({ name: 'Symposium', event_date: '2026-11-01' });
    const eventId = eventRes.body.id;
    createdEventIds.push(eventId);

    const bomRes = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', path.join(FIXTURES_DIR, 'bom-crlf-quoted.csv'));
    expect(bomRes.status).toBe(200);
    expect(bomRes.body.accepted).toBe(2);

    const multiRes = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', path.join(FIXTURES_DIR, 'multiline-quoted.csv'));
    expect(multiRes.status).toBe(200);
    expect(multiRes.body.accepted).toBe(1);
    expect(multiRes.body.rejected.map((r) => r.row)).toEqual([2, 4]);
  });

  it('returns 404 for unknown event and 400 for invalid event ids', async () => {
    const badIds = ['abc', '0', '-5', '999999999999'];
    for (const badId of badIds) {
      const res = await authed(app)
        .post(`/events/${badId}/upload`)
        .attach('file', path.join(FIXTURES_DIR, 'bom-crlf-quoted.csv'));
      expect(res.status).toBe(400);
      expect(res.body).toHaveProperty('error');
    }

    const notFound = await authed(app)
      .post('/events/999999/upload')
      .attach('file', path.join(FIXTURES_DIR, 'bom-crlf-quoted.csv'));
    expect(notFound.status).toBe(404);
    expect(notFound.body).toHaveProperty('error');
  });

  it('returns 400 for missing file, wrong type, empty file, and missing headers', async () => {
    const eventRes = await authed(app)
      .post('/events')
      .send({ name: 'Error Cases Event', event_date: '2026-11-05' });
    const eventId = eventRes.body.id;
    createdEventIds.push(eventId);

    const noFile = await authed(app).post(`/events/${eventId}/upload`);
    expect(noFile.status).toBe(400);

    const wrongType = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', Buffer.from('not a csv'), {
        filename: 'photo.png',
        contentType: 'image/png',
      });
    expect(wrongType.status).toBe(400);

    const emptyFile = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', Buffer.from(''), {
        filename: 'empty.csv',
        contentType: 'text/csv',
      });
    expect(emptyFile.status).toBe(400);

    const missingHeaders = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', path.join(FIXTURES_DIR, 'missing-headers.csv'));
    expect(missingHeaders.status).toBe(400);
  });

  it('returns 413 JSON for oversized file (>2 MB) and >5000 rows', async () => {
    const eventRes = await authed(app)
      .post('/events')
      .send({ name: 'Limits Event', event_date: '2026-11-10' });
    const eventId = eventRes.body.id;
    createdEventIds.push(eventId);

    const bigBuffer = Buffer.alloc(2 * 1024 * 1024 + 100, 'a');
    const overSize = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', bigBuffer, {
        filename: 'huge.csv',
        contentType: 'text/csv',
      });
    expect(overSize.status).toBe(413);
    expect(overSize.body).toHaveProperty('error');

    const lines = ['name,email'];
    for (let i = 1; i <= 5001; i++) {
      lines.push(`User ${i},u${i}@example.com`);
    }
    const overRows = await authed(app)
      .post(`/events/${eventId}/upload`)
      .attach('file', Buffer.from(lines.join('\n')), {
        filename: 'many.csv',
        contentType: 'text/csv',
      });
    expect(overRows.status).toBe(413);
    expect(overRows.body).toHaveProperty('error');
  });

  it('never leaks internal details on unexpected 500 errors', async () => {
    const failingPool = {
      query: async () => {
        throw new Error('FATAL: password authentication failed for secret_user');
      },
    };
    const errorApp = createApp({ pool: failingPool, redis, auth: TEST_AUTH });

    const res = await authed(errorApp)
      .post('/events')
      .send({ name: 'Should Fail', event_date: '2026-12-01' });

    expect(res.status).toBe(500);
    expect(res.body).toEqual({ error: 'Internal server error' });
    expect(JSON.stringify(res.body)).not.toContain('secret_user');
  });
});
