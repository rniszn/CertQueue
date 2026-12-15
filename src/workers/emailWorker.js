import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Worker } from 'bullmq';
import { loadConfig } from '../config/env.js';
import { createPool, checkDbHealth } from '../db/pool.js';
import { createEmailDriver } from '../email/driver.js';
import { EMAIL_QUEUE } from '../queue/constants.js';
import { getBullMQConnectionOptions } from '../queue/redis.js';
import { processEmailJob } from './emailProcessor.js';
import { registerProcessHandlers } from '../utils/processHandlers.js';

/**
 * Starts a BullMQ Worker for the email delivery queue with rate limiting.
 * Delivery is at-least-once: a crash after sending but before saving 'sent'
 * in PostgreSQL can resend on retry; the deterministic Message-ID makes this visible.
 */
export function startEmailWorker({
  pool,
  redisUrl,
  prefix,
  storageDir,
  emailDriver,
  concurrency = 2,
  rateMax = 1,
  rateDurationMs = 1000,
  rateLimitBackoffMs = 10000,
  maxRateLimitDeferrals = 20,
}) {
  const resolvedStorageDir = path.resolve(storageDir);
  const worker = new Worker(
    EMAIL_QUEUE,
    async (job) => {
      const { certificateId } = job.data;
      return processEmailJob(
        certificateId,
        {
          pool,
          storageDir: resolvedStorageDir,
          emailDriver,
          onRateLimit: (ms) => worker.rateLimit(ms),
          rateLimitBackoffMs,
          maxRateLimitDeferrals,
        },
        job
      );
    },
    {
      connection: getBullMQConnectionOptions(redisUrl),
      prefix,
      concurrency,
      limiter: {
        max: rateMax,
        duration: rateDurationMs,
      },
    }
  );

  worker.on('error', (err) => {
    console.error(`Email worker error (code=${err?.code ?? 'none'})`);
  });

  worker.on('failed', (job, err) => {
    const certId = job?.data?.certificateId ?? 'unknown';
    console.error(
      `Email job ${job?.id ?? 'unknown'} failed for certificate ${certId} (code=${err?.code ?? 'none'}, responseCode=${err?.responseCode ?? 'none'})`
    );
  });

  return worker;
}

const isCli =
  process.argv[1] &&
  path.resolve(process.argv[1]) ===
    path.resolve(fileURLToPath(import.meta.url));

if (isCli) {
  registerProcessHandlers();
  (async () => {
    const config = loadConfig(process.env, { requireAuth: false });
    const emailDriver = createEmailDriver(config);
    const pool = createPool(config.databaseUrl);
    const storageDir = path.resolve(config.storageDir);

    await checkDbHealth(pool);
    if (typeof emailDriver.verify === 'function') {
      try {
        await emailDriver.verify();
      } catch (err) {
        console.error(
          `SMTP verification failed at startup (code=${err?.code ?? 'none'})`
        );
        await pool.end();
        process.exit(1);
      }
    }

    const worker = startEmailWorker({
      pool,
      redisUrl: config.redisUrl,
      prefix: config.queuePrefix,
      storageDir,
      emailDriver,
      concurrency: config.emailWorkerConcurrency,
      rateMax: config.emailRateMax,
      rateDurationMs: config.emailRateDurationMs,
      rateLimitBackoffMs: config.emailRateLimitBackoffMs,
      maxRateLimitDeferrals: config.emailMaxRateLimitDeferrals,
    });

    console.log(
      `CertQueue email worker listening on ${EMAIL_QUEUE} (prefix=${config.queuePrefix}, driver=${config.emailDriver}, concurrency=${config.emailWorkerConcurrency}, rate=${config.emailRateMax}/${config.emailRateDurationMs}ms)`
    );

    let shuttingDown = false;
    async function shutdown(signal) {
      if (shuttingDown) return;
      shuttingDown = true;
      console.log(`Received ${signal}, shutting down email worker...`);
      await worker.close();
      if (typeof emailDriver.close === 'function') {
        emailDriver.close();
      }
      await pool.end();
      process.exit(0);
    }

    process.on('SIGINT', () => shutdown('SIGINT'));
    process.on('SIGTERM', () => shutdown('SIGTERM'));
  })().catch((err) => {
    console.error(`Failed to start email worker (code=${err?.code ?? 'none'})`);
    process.exit(1);
  });
}
