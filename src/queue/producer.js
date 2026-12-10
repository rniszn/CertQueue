import { FlowProducer, Queue } from 'bullmq';
import {
  EMAIL_JOB_NAME,
  EMAIL_JOB_OPTIONS,
  EMAIL_QUEUE,
  ENQUEUE_BATCH_SIZE,
  PDF_JOB_NAME,
  PDF_JOB_OPTIONS,
  PDF_QUEUE,
  emailJobId,
  pdfJobId,
} from './constants.js';
import { getBullMQConnectionOptions } from './redis.js';

const REDIS_OP_TIMEOUT_MS = 2000;

async function withTimeout(promise, ms = REDIS_OP_TIMEOUT_MS, label = 'Redis operation timeout') {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(label)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

function buildFlowTree(certificateId) {
  return {
    name: EMAIL_JOB_NAME,
    queueName: EMAIL_QUEUE,
    data: { certificateId },
    opts: {
      ...EMAIL_JOB_OPTIONS,
      jobId: emailJobId(certificateId),
    },
    children: [
      {
        name: PDF_JOB_NAME,
        queueName: PDF_QUEUE,
        data: { certificateId },
        opts: {
          ...PDF_JOB_OPTIONS,
          jobId: pdfJobId(certificateId),
          failParentOnFailure: true,
        },
      },
    ],
  };
}

function isLockedError(err) {
  return /locked/i.test(String(err?.message || ''));
}

/**
 * Creates the BullMQ Flow producer and shared Queue handles for a given prefix.
 */
export function createProducer({
  pool,
  redisUrl,
  prefix = 'certqueue',
  flowProducer: injectedFlowProducer = null,
}) {
  const failFastOpts = {
    enableOfflineQueue: false,
    connectTimeout: REDIS_OP_TIMEOUT_MS,
  };
  const flowConnection = getBullMQConnectionOptions(redisUrl, failFastOpts);
  const queueConnection = getBullMQConnectionOptions(redisUrl, failFastOpts);

  const flowProducer =
    injectedFlowProducer ||
    new FlowProducer({ connection: flowConnection, prefix });
  const pdfQueue = new Queue(PDF_QUEUE, { connection: queueConnection, prefix });
  const emailQueue = new Queue(EMAIL_QUEUE, {
    connection: queueConnection,
    prefix,
  });

  if (typeof flowProducer.on === 'function') {
    flowProducer.on('error', () => {});
  }
  pdfQueue.on('error', () => {});
  emailQueue.on('error', () => {});

  /**
   * Claims pending certificates in PostgreSQL first (chunks of 500 with FOR UPDATE SKIP LOCKED),
   * then enqueues one BullMQ Flow per claimed certificate.
   *
   * Note: If the process crashes between the DB claim ('queued') and addBulk(), those rows stay
   * 'queued' with no Redis job. M6 recovery handles this by finding stale 'queued' rows that have
   * no corresponding job in Redis and re-adding them (safe because job IDs are deterministic).
   */
  async function enqueuePending(eventId) {
    let enqueued = 0;

    while (true) {
      const { rows } = await pool.query(
        `UPDATE certificates
         SET status = 'queued', updated_at = NOW()
         WHERE id IN (
           SELECT id
           FROM certificates
           WHERE event_id = $1 AND status = 'pending'
           ORDER BY id
           LIMIT $2
           FOR UPDATE SKIP LOCKED
         )
         RETURNING id`,
        [eventId, ENQUEUE_BATCH_SIZE]
      );

      if (rows.length === 0) {
        break;
      }

      const claimedIds = rows.map((row) => row.id);
      const trees = claimedIds.map(buildFlowTree);

      try {
        await withTimeout(
          flowProducer.addBulk(trees),
          REDIS_OP_TIMEOUT_MS,
          'Redis enqueue timeout'
        );
        enqueued += claimedIds.length;
      } catch (err) {
        console.error('Failed to enqueue certificate batch:', err);
        await pool.query(
          `UPDATE certificates
           SET status = 'pending', updated_at = NOW()
           WHERE id = ANY($1::int[]) AND status = 'queued'`,
          [claimedIds]
        );
        return { enqueued, enqueue_failed: true };
      }
    }

    return { enqueued, enqueue_failed: false };
  }

  /**
   * Removes any non-active leftover parent/child jobs for certificateId
   * (parent email job first with removeChildren: false, then child PDF job).
   * Returns { skippedActive: true } if either job is currently active or locked.
   */
  async function removeJobsForCertificate(certificateId, { emailOnly = false } = {}) {
    const emailJob = await withTimeout(emailQueue.getJob(emailJobId(certificateId)));
    const pdfJob = emailOnly
      ? null
      : await withTimeout(pdfQueue.getJob(pdfJobId(certificateId)));

    const [emailState, pdfState] = await Promise.all([
      emailJob ? withTimeout(emailJob.getState()) : null,
      pdfJob ? withTimeout(pdfJob.getState()) : null,
    ]);

    if (emailState === 'active' || pdfState === 'active') {
      return { skippedActive: true };
    }

    try {
      if (emailJob) {
        await withTimeout(emailJob.remove({ removeChildren: false }));
      }
      if (pdfJob) {
        await withTimeout(pdfJob.remove());
      }
    } catch (err) {
      if (isLockedError(err)) {
        return { skippedActive: true };
      }
      throw err;
    }

    return { skippedActive: false };
  }

  async function enqueueFlowsForIds(ids) {
    if (!ids || ids.length === 0) {
      return;
    }
    const trees = ids.map(buildFlowTree);
    await withTimeout(
      flowProducer.addBulk(trees),
      REDIS_OP_TIMEOUT_MS,
      'Redis enqueue timeout'
    );
  }

  async function enqueueEmailOnly(certificateId) {
    await withTimeout(
      emailQueue.add(
        EMAIL_JOB_NAME,
        { certificateId },
        {
          ...EMAIL_JOB_OPTIONS,
          jobId: emailJobId(certificateId),
        }
      ),
      REDIS_OP_TIMEOUT_MS,
      'Redis email enqueue timeout'
    );
  }

  function getQueues() {
    return { pdfQueue, emailQueue };
  }

  async function close() {
    const tasks = [pdfQueue.close(), emailQueue.close()];
    if (!injectedFlowProducer && typeof flowProducer.close === 'function') {
      tasks.push(flowProducer.close());
    }
    let timer;
    await Promise.race([
      Promise.allSettled(tasks),
      new Promise((resolve) => {
        timer = setTimeout(resolve, 500);
      }),
    ]);
    clearTimeout(timer);
  }

  return {
    enqueuePending,
    removeJobsForCertificate,
    enqueueFlowsForIds,
    enqueueEmailOnly,
    getQueues,
    close,
  };
}
