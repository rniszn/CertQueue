import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadConfig } from '../config/env.js';
import { createPool, checkDbHealth } from '../db/pool.js';
import { createProducer } from '../queue/producer.js';
import { emailJobId, pdfJobId } from '../queue/constants.js';
import { registerProcessHandlers } from '../utils/processHandlers.js';

const RECOVERY_LOCK_KEY = 642026;
const LOOKUP_BATCH_SIZE = 50;
const REDIS_LOOKUP_TIMEOUT_MS = 2000;
const LIVE_STATES = new Set([
  'waiting',
  'active',
  'delayed',
  'prioritized',
  'waiting-children',
]);

async function withTimeout(promise, ms = REDIS_LOOKUP_TIMEOUT_MS) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error('Redis recovery timeout')),
          ms
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function isRedisConnectivityError(err) {
  const msg = String(err?.message || '');
  return (
    err?.code === 'ECONNREFUSED' ||
    err?.code === 'ETIMEDOUT' ||
    /timeout|stream isn't writeable|connection is closed/i.test(msg)
  );
}

async function inspectJobsBatch(rows, pdfQueue, emailQueue) {
  const results = [];
  for (let i = 0; i < rows.length; i += LOOKUP_BATCH_SIZE) {
    const chunk = rows.slice(i, i + LOOKUP_BATCH_SIZE);
    // Cost: 2 getJob calls (+ getState if found) per candidate; batched in parallel groups.
    const inspected = await Promise.all(
      chunk.map(async (row) => {
        const [pdfJob, emailJob] = await Promise.all([
          withTimeout(pdfQueue.getJob(pdfJobId(row.id))),
          withTimeout(emailQueue.getJob(emailJobId(row.id))),
        ]);
        const [pdfState, emailState] = await Promise.all([
          pdfJob ? withTimeout(pdfJob.getState()) : null,
          emailJob ? withTimeout(emailJob.getState()) : null,
        ]);
        return { row, pdfJob, emailJob, pdfState, emailState };
      })
    );
    results.push(...inspected);
  }
  return results;
}

/**
 * Reconciles stale non-terminal PostgreSQL rows against Redis using keyset pagination,
 * a PostgreSQL advisory lock, and a per-run time budget.
 */
export async function runRecoveryOnce({
  pool,
  producer,
  staleAfterMs = 120000,
  pageSize = 500,
  runBudgetMs = 30000,
  startAfterId = 0,
  shouldStop = () => false,
}) {
  const lockClient = await pool.connect();
  let acquired = false;

  try {
    const lockRes = await lockClient.query(
      'SELECT pg_try_advisory_lock($1) AS acquired',
      [RECOVERY_LOCK_KEY]
    );
    acquired = Boolean(lockRes.rows[0]?.acquired);
  } catch (err) {
    lockClient.release();
    throw err;
  }

  if (!acquired) {
    lockClient.release();
    console.log('Recovery skipped: another sweeper holds the advisory lock');
    return {
      locked: false,
      scanned: 0,
      recovered: 0,
      skippedActive: 0,
      failed: 0,
      redisError: false,
      nextCursor: 0,
    };
  }

  const { pdfQueue, emailQueue } = producer.getQueues();
  const startTime = Date.now();
  let lastId = startAfterId;
  let budgetExceeded = false;
  let scanned = 0;
  let recovered = 0;
  let skippedActive = 0;
  let failed = 0;
  let redisError = false;

  try {
    while (true) {
      if (shouldStop() || Date.now() - startTime >= runBudgetMs) {
        budgetExceeded = true;
        break;
      }

      const { rows } = await pool.query(
        `SELECT id, event_id, status
         FROM certificates
         WHERE status IN ('pending', 'queued', 'generating', 'generated', 'sending')
           AND updated_at < NOW() - ($1 * interval '1 millisecond')
           AND id > $2
         ORDER BY id
         LIMIT $3`,
        [staleAfterMs, lastId, pageSize]
      );

      if (rows.length === 0) {
        break;
      }
      scanned += rows.length;

      let inspected;
      try {
        inspected = await inspectJobsBatch(rows, pdfQueue, emailQueue);
      } catch (err) {
        console.error(
          `Recovery pass aborted: Redis unreachable (code=${err?.code ?? 'none'})`
        );
        redisError = true;
        break;
      }

      for (const item of inspected) {
        if (Date.now() - startTime >= runBudgetMs) {
          budgetExceeded = true;
          break;
        }

        const { row, pdfJob, emailJob, pdfState, emailState } = item;
        lastId = row.id;

        if (pdfState === 'active' || emailState === 'active') {
          skippedActive += 1;
          continue;
        }

        if (
          row.status === 'pending' ||
          row.status === 'queued' ||
          row.status === 'generating'
        ) {
          // Healthy only if PDF job is live AND email parent is live.
          // If email parent is 'waiting-children' with no PDF child, treat as broken and recover.
          const pdfLive = pdfJob !== null && LIVE_STATES.has(pdfState);
          const emailLive = emailJob !== null && LIVE_STATES.has(emailState);
          const healthy = pdfLive && emailLive;

          if (healthy) {
            continue;
          }

          try {
            const removal = await producer.removeJobsForCertificate(row.id);
            if (removal.skippedActive) {
              skippedActive += 1;
              continue;
            }
          } catch (err) {
            console.error(
              `Recovery job removal failed for certificate ${row.id} (code=${err?.code ?? 'none'})`
            );
            if (isRedisConnectivityError(err)) {
              redisError = true;
              break;
            }
            failed += 1;
            continue;
          }

          const prevStatus = row.status;
          let transitioned = false;
          if (prevStatus !== 'queued') {
            const upd = await pool.query(
              `UPDATE certificates
               SET status = 'queued', updated_at = NOW()
               WHERE id = $1 AND status = $2`,
              [row.id, prevStatus]
            );
            if (upd.rowCount === 0) {
              continue;
            }
            transitioned = true;
          }

          try {
            await producer.enqueueFlowsForIds([row.id]);
            recovered += 1;
            console.log(
              `Recovery re-enqueued flow for certificate ${row.id} (event ${row.event_id}, from ${prevStatus})`
            );
          } catch (err) {
            console.error(
              `Recovery flow re-add failed for certificate ${row.id} (event ${row.event_id}, code=${err?.code ?? 'none'})`
            );
            if (transitioned) {
              await pool
                .query(
                  `UPDATE certificates
                   SET status = $2, updated_at = NOW()
                   WHERE id = $1 AND status = 'queued'`,
                  [row.id, prevStatus]
                )
                .catch(() => {});
            }
            if (isRedisConnectivityError(err)) {
              redisError = true;
              break;
            }
            failed += 1;
          }
        } else if (row.status === 'generated' || row.status === 'sending') {
          const emailLive = emailJob !== null && LIVE_STATES.has(emailState);
          if (emailLive) {
            continue;
          }

          try {
            const removal = await producer.removeJobsForCertificate(row.id, {
              emailOnly: true,
            });
            if (removal.skippedActive) {
              skippedActive += 1;
              continue;
            }
            await producer.enqueueEmailOnly(row.id);
            recovered += 1;
            console.log(
              `Recovery re-enqueued email for certificate ${row.id} (event ${row.event_id}, status ${row.status})`
            );
          } catch (err) {
            console.error(
              `Recovery email re-add failed for certificate ${row.id} (event ${row.event_id}, code=${err?.code ?? 'none'})`
            );
            if (isRedisConnectivityError(err)) {
              redisError = true;
              break;
            }
            failed += 1;
          }
        }
      }

      if (redisError || budgetExceeded) {
        break;
      }
    }
  } finally {
    await lockClient
      .query('SELECT pg_advisory_unlock($1)', [RECOVERY_LOCK_KEY])
      .catch(() => {});
    lockClient.release();
  }

  return {
    locked: true,
    scanned,
    recovered,
    skippedActive,
    failed,
    redisError,
    nextCursor: budgetExceeded ? lastId : 0,
  };
}

const isCli =
  process.argv[1] &&
  path.resolve(process.argv[1]) ===
    path.resolve(fileURLToPath(import.meta.url));

if (isCli) {
  registerProcessHandlers();
  (async () => {
    const config = loadConfig(process.env, { requireAuth: false });
    const pool = createPool(config.databaseUrl);
    const producer = createProducer({
      pool,
      redisUrl: config.redisUrl,
      prefix: config.queuePrefix,
    });

    await checkDbHealth(pool);
    const once = process.argv.includes('--once');

    if (once) {
      const summary = await runRecoveryOnce({
        pool,
        producer,
        staleAfterMs: config.recoveryStaleAfterMs,
        runBudgetMs: config.recoveryRunBudgetMs,
      });
      console.log('Recovery --once summary:', JSON.stringify(summary));
      await producer.close();
      await pool.end();
      process.exit(0);
    }

    let running = false;
    let stopping = false;
    let cursor = 0;
    let activePassPromise = null;
    const tick = async () => {
      if (running || stopping) return;
      running = true;
      activePassPromise = (async () => {
        try {
          const summary = await runRecoveryOnce({
            pool,
            producer,
            staleAfterMs: config.recoveryStaleAfterMs,
            runBudgetMs: config.recoveryRunBudgetMs,
            startAfterId: cursor,
            shouldStop: () => stopping,
          });
          cursor = summary.nextCursor ?? 0;
        } catch (err) {
          console.error(
            `Recovery tick error (code=${err?.code ?? 'none'})`
          );
        } finally {
          running = false;
          activePassPromise = null;
        }
      })();
      await activePassPromise;
    };

    console.log(
      `CertQueue recovery sweeper started (prefix=${config.queuePrefix}, interval=${config.recoveryIntervalMs}ms, staleAfter=${config.recoveryStaleAfterMs}ms)`
    );
    await tick();
    const interval = setInterval(tick, config.recoveryIntervalMs);

    async function shutdown(signal) {
      if (stopping) return;
      stopping = true;
      clearInterval(interval);
      console.log(`Received ${signal}, shutting down recovery sweeper...`);
      if (activePassPromise) {
        await Promise.race([
          activePassPromise.catch(() => {}),
          new Promise((resolve) => setTimeout(resolve, 10000)),
        ]);
      }
      await producer.close().catch(() => {});
      await pool.end().catch(() => {});
      process.exit(0);
    }

    process.on('SIGINT', () => shutdown('SIGINT'));
    process.on('SIGTERM', () => shutdown('SIGTERM'));
  })().catch((err) => {
    console.error(`Failed to start recovery sweeper (code=${err?.code ?? 'none'})`);
    process.exit(1);
  });
}
