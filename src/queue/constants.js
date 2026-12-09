export const PDF_QUEUE = 'pdf-generation';
export const EMAIL_QUEUE = 'email-delivery';

export const PDF_JOB_NAME = 'generate-pdf';
export const EMAIL_JOB_NAME = 'send-email';

export const ENQUEUE_BATCH_SIZE = 500;

export const ALL_STATUSES = Object.freeze([
  'pending',
  'queued',
  'generating',
  'generated',
  'sending',
  'sent',
  'failed',
]);

// attempts and backoff will be added in M6 Reliability.
export const DEFAULT_JOB_OPTIONS = Object.freeze({
  removeOnComplete: { count: 1000 },
  removeOnFail: { count: 1000 },
});

export const EMAIL_JOB_OPTIONS = Object.freeze({
  ...DEFAULT_JOB_OPTIONS,
  attempts: 5,
  backoff: { type: 'exponential', delay: 5000 },
});

export function pdfJobId(certificateId) {
  return `cert-${certificateId}-pdf`;
}

export function emailJobId(certificateId) {
  return `cert-${certificateId}-email`;
}
