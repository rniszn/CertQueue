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

export const RETRYABLE_ERRORS = Object.freeze([
  'PDF generation failed',
  'Email delivery failed',
  'Certificate PDF missing',
]);

export const DEFAULT_JOB_OPTIONS = Object.freeze({
  removeOnComplete: { age: 3600, count: 1000 },
  removeOnFail: { age: 7 * 24 * 3600, count: 5000 },
});

export const PDF_JOB_OPTIONS = Object.freeze({
  ...DEFAULT_JOB_OPTIONS,
  attempts: 3,
  backoff: { type: 'exponential', delay: 2000 },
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
