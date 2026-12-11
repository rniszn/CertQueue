import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import multer from 'multer';
import { createBullBoard } from '@bull-board/api';
import { BullMQAdapter } from '@bull-board/api/bullMQAdapter';
import { ExpressAdapter } from '@bull-board/express';
import { checkDbHealth } from './db/pool.js';
import { checkRedisHealth } from './queue/redis.js';
import { createBasicAuth } from './middleware/auth.js';
import { requireClientHeader } from './middleware/csrf.js';
import {
  adminSecurityHeaders,
  noStoreHeaders,
  securityHeaders,
} from './middleware/security.js';
import { createEventsRouter } from './routes/events.js';
import { createCertificatesRouter } from './routes/certificates.js';
import { CsvValidationError } from './services/csvValidator.js';

const PUBLIC_DIR = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '../public'
);

/**
 * Creates the Express application with injected dependencies.
 * Fails closed unless auth: false is passed explicitly for isolated tests.
 * Middleware order: security headers -> /health -> auth -> CSRF -> routes/static.
 */
export function createApp({
  pool,
  redis,
  producer = null,
  auth,
  storageDir = './storage/pdfs',
  authThrottleOptions = {},
  trustProxy = false,
}) {
  if (auth !== false && (!auth || !auth.user || !auth.pass)) {
    throw new Error('Basic auth configuration (auth.user and auth.pass) is required');
  }

  const app = express();
  if (trustProxy !== false) {
    app.set('trust proxy', trustProxy);
  }
  app.use(securityHeaders);

  // Public health check (no auth required)
  app.get('/health', async (_req, res) => {
    const [dbResult, redisResult] = await Promise.allSettled([
      checkDbHealth(pool),
      checkRedisHealth(redis),
    ]);

    const postgresUp = dbResult.status === 'fulfilled';
    const redisUp = redisResult.status === 'fulfilled';
    const healthy = postgresUp && redisUp;

    res.status(healthy ? 200 : 503).json({
      status: healthy ? 'ok' : 'degraded',
      postgres: postgresUp ? 'up' : `down: ${dbResult.reason?.message || 'error'}`,
      redis: redisUp ? 'up' : `down: ${redisResult.reason?.message || 'error'}`,
    });
  });

  // Protect all remaining routes and static UI with Basic Auth
  if (auth !== false) {
    app.use(
      createBasicAuth({
        user: auth.user,
        pass: auth.pass,
        ...authThrottleOptions,
      })
    );
  }

  // Parse JSON only after Basic Auth so unauthenticated bodies are never parsed
  app.use(express.json({ limit: '10kb' }));

  // CSRF defence on all mutating requests (irrelevant under /admin since bull-board is read-only)
  app.use(requireClientHeader);

  app.use('/events', noStoreHeaders, createEventsRouter({ pool, producer }));
  app.use(
    '/certificates',
    noStoreHeaders,
    createCertificatesRouter({ pool, storageDir })
  );

  app.get('/admin/stats', noStoreHeaders, async (_req, res) => {
    if (!producer || typeof producer.getQueues !== 'function') {
      return res.status(503).json({ error: 'Queue stats unavailable' });
    }
    try {
      const { pdfQueue, emailQueue } = producer.getQueues();
      const [pdf, email] = await Promise.all([
        pdfQueue.getJobCounts(),
        emailQueue.getJobCounts(),
      ]);
      return res.status(200).json({ pdf, email });
    } catch {
      return res.status(503).json({ error: 'Queue stats unavailable' });
    }
  });

  if (producer && typeof producer.getQueues === 'function') {
    const serverAdapter = new ExpressAdapter();
    serverAdapter.setBasePath('/admin/queues');
    const { pdfQueue, emailQueue } = producer.getQueues();
    createBullBoard({
      queues: [
        new BullMQAdapter(pdfQueue, { readOnlyMode: true }),
        new BullMQAdapter(emailQueue, { readOnlyMode: true }),
      ],
      serverAdapter,
    });
    app.use('/admin/queues', adminSecurityHeaders, serverAdapter.getRouter());
  }

  app.use(express.static(PUBLIC_DIR));

  // JSON 404 handler for unknown routes
  app.use((_req, res) => {
    res.status(404).json({ error: 'Not found' });
  });

  // JSON error handler for Multer, CSV validation, body-parser, and unexpected errors
  app.use((err, _req, res, _next) => {
    if (err instanceof multer.MulterError) {
      const status = err.code === 'LIMIT_FILE_SIZE' ? 413 : 400;
      const message =
        err.code === 'LIMIT_FILE_SIZE'
          ? 'Uploaded file exceeds the 2 MB limit'
          : err.message;
      return res.status(status).json({ error: message });
    }

    if (err instanceof CsvValidationError) {
      return res.status(err.status).json({ error: err.message });
    }

    if (err?.type === 'entity.too.large') {
      return res.status(413).json({ error: 'Request body exceeds 10kb limit' });
    }

    if (err?.type === 'entity.parse.failed') {
      return res.status(400).json({ error: 'Invalid JSON request body' });
    }

    console.error('Unhandled API error:', err);
    return res.status(500).json({ error: 'Internal server error' });
  });

  return app;
}
