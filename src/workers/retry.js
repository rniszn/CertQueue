import { UnrecoverableError } from 'bullmq';

/**
 * Returns true if the failure is permanent (UnrecoverableError or no attempts remaining).
 */
export function isFinalFailure(job, err) {
  if (err instanceof UnrecoverableError || err?.name === 'UnrecoverableError') {
    return true;
  }
  if (!job) {
    return true;
  }
  const maxAttempts = job.opts?.attempts ?? 1;
  return job.attemptsMade + 1 >= maxAttempts;
}
