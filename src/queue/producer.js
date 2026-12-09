import { FlowProducer, Queue } from 'bullmq';
import {
  DEFAULT_JOB_OPTIONS,
  EMAIL_JOB_NAME,
  EMAIL_JOB_OPTIONS,
  EMAIL_QUEUE,
  ENQUEUE_BATCH_SIZE,
  PDF_JOB_NAME,
  PDF_QUEUE,
  emailJobId,
  pdfJobId,
} from './constants.js';
import { getBullMQConnectionOptions } from './redis.js';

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
          ...DEFAULT_JOB_OPTIONS,
          jobId: pdfJobId(certificateId),
          failParentOnFailure: true,
        },
      },
    ],
  };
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
  const flowConnection = getBullMQConnectionOptions(redisUrl, {
    enableOfflineQueue: false,
    connectTimeout: 2000,
  });
  const queueConnection = getBullMQConnectionOptions(redisUrl);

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

      let timer;
      try {
        await Promise.race([
          flowProducer.addBulk(trees),
          new Promise((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('Redis enqueue timeout')),
              2000
            );
          }),
        ]);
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
      } finally {
        clearTimeout(timer);
      }
    }

    return { enqueued, enqueue_failed: false };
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
    getQueues,
    close,
  };
}
