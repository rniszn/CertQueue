import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Worker } from 'bullmq';
import { loadConfig } from '../config/env.js';
import { createPool, checkDbHealth } from '../db/pool.js';
import { PDF_QUEUE } from '../queue/constants.js';
import { getBullMQConnectionOptions } from '../queue/redis.js';
import { processPdfJob, safeErrorMessage } from './pdfProcessor.js';
import {
  ensureWritableStorageDir,
  registerProcessHandlers,
} from '../utils/processHandlers.js';

/**
 * Starts a BullMQ Worker for the PDF generation queue.
 */
export function startPdfWorker({
  pool,
  redisUrl,
  prefix,
  storageDir,
  concurrency = 4,
  generatePdf,
}) {
  const resolvedStorageDir = path.resolve(storageDir);
  const worker = new Worker(
    PDF_QUEUE,
    async (job) => {
      const { certificateId } = job.data;
      return processPdfJob(
        certificateId,
        { pool, storageDir: resolvedStorageDir, generatePdf },
        job
      );
    },
    {
      connection: getBullMQConnectionOptions(redisUrl),
      prefix,
      concurrency,
    }
  );

  worker.on('error', (err) => {
    console.error(`PDF worker error (code=${err?.code ?? 'none'})`);
  });

  worker.on('failed', (job, err) => {
    const certId = job?.data?.certificateId ?? 'unknown';
    console.error(
      `PDF job ${job?.id ?? 'unknown'} failed for certificate ${certId}: ${safeErrorMessage(err)}`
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
  const config = loadConfig(process.env, { requireAuth: false });
  const pool = createPool(config.databaseUrl);
  const storageDir = ensureWritableStorageDir(config.storageDir);

  checkDbHealth(pool)
    .then(() => {
      const worker = startPdfWorker({
        pool,
        redisUrl: config.redisUrl,
        prefix: config.queuePrefix,
        storageDir,
        concurrency: config.pdfWorkerConcurrency,
      });

      console.log(
        `CertQueue PDF worker listening on ${PDF_QUEUE} (prefix=${config.queuePrefix}, concurrency=${config.pdfWorkerConcurrency})`
      );

      let shuttingDown = false;
      async function shutdown(signal) {
        if (shuttingDown) return;
        shuttingDown = true;
        console.log(`Received ${signal}, shutting down PDF worker...`);
        await worker.close();
        await pool.end();
        process.exit(0);
      }

      process.on('SIGINT', () => shutdown('SIGINT'));
      process.on('SIGTERM', () => shutdown('SIGTERM'));
    })
    .catch((err) => {
      console.error('Failed to start PDF worker:', err);
      process.exit(1);
    });
}
