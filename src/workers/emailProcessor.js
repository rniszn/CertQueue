import path from 'node:path';
import { UnrecoverableError, Worker } from 'bullmq';
import { classifyEmailError } from '../email/classify.js';
import { isValidPdfFile } from '../services/pdfGenerator.js';
import { isFinalFailure } from './retry.js';

let loggedAuthError = false;

function stripControlChars(value) {
  return String(value ?? '')
    .replace(/[\x00-\x1F\x7F]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function escapeHtml(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function safeErrorMessage(err) {
  switch (err?.message) {
    case 'Certificate PDF missing':
      return 'Certificate PDF missing';
    case 'Certificate record not found':
      return 'Certificate record not found';
    case 'Event record not found':
      return 'Event record not found';
    case 'Email delivery rejected':
      return 'Email delivery rejected';
    default:
      return 'Email delivery failed';
  }
}

function isRateLimitError(err) {
  return (
    err?.name === 'RateLimitError' ||
    err?.message === 'bullmq:rateLimitExceeded'
  );
}

/**
 * Processes a single email delivery job for certificateId.
 *
 * Delivery is at-least-once: if the worker crashes after emailDriver.send()
 * succeeds but before PostgreSQL is updated to 'sent', a retry from 'sending'
 * can resend the email. The deterministic Message-ID makes duplicates traceable.
 */
export async function processEmailJob(
  certificateId,
  {
    pool,
    storageDir,
    emailDriver,
    onRateLimit,
    rateLimitBackoffMs = 10000,
    maxRateLimitDeferrals = 20,
  },
  job = null
) {
  const claimRes = await pool.query(
    `UPDATE certificates
     SET status = 'sending', updated_at = NOW()
     WHERE id = $1 AND status IN ('generated', 'sending')
     RETURNING id, event_id, name, email, pdf_path`,
    [certificateId]
  );

  if (claimRes.rowCount === 0) {
    const existingRes = await pool.query(
      'SELECT status FROM certificates WHERE id = $1',
      [certificateId]
    );
    if (existingRes.rowCount === 0) {
      throw new UnrecoverableError('Certificate record not found');
    }
    const { status } = existingRes.rows[0];
    if (status === 'sent' || status === 'failed') {
      console.log(
        `Email job no-op for certificate ${certificateId}: current status is ${status}`
      );
      return { skipped: true, status };
    }
    // pending, queued, or generating means the parent ran before PDF finished
    throw new Error('Certificate PDF not ready yet');
  }

  const cert = claimRes.rows[0];
  let sentSucceeded = false;

  try {
    const eventRes = await pool.query(
      'SELECT name, event_date FROM events WHERE id = $1',
      [cert.event_id]
    );
    if (eventRes.rowCount === 0) {
      throw new UnrecoverableError('Event record not found');
    }
    const event = eventRes.rows[0];

    if (!cert.pdf_path || typeof cert.pdf_path !== 'string') {
      throw new UnrecoverableError('Certificate PDF missing');
    }

    const absRoot = path.resolve(storageDir);
    const absPdfPath = path.resolve(absRoot, cert.pdf_path);
    if (!absPdfPath.startsWith(absRoot + path.sep)) {
      throw new UnrecoverableError('Certificate PDF missing');
    }

    if (!(await isValidPdfFile(absPdfPath))) {
      throw new UnrecoverableError('Certificate PDF missing');
    }

    const safeName = stripControlChars(cert.name);
    const safeEventName = stripControlChars(event.name);
    const subject = `Your certificate for ${safeEventName}`;
    const messageId = `<cert-${cert.id}@certqueue.local>`;

    const text = [
      `Hello ${safeName},`,
      '',
      `Thank you for participating in ${safeEventName}.`,
      'Your certificate of participation is attached as a PDF.',
      '',
      'Best regards,',
      'CertQueue',
    ].join('\n');

    const html = [
      `<p>Hello ${escapeHtml(safeName)},</p>`,
      `<p>Thank you for participating in <strong>${escapeHtml(safeEventName)}</strong>.</p>`,
      '<p>Your certificate of participation is attached as a PDF.</p>',
      '<p>Best regards,<br>CertQueue</p>',
    ].join('\n');

    const attachments = [
      {
        filename: `certificate-${cert.id}.pdf`,
        path: absPdfPath,
        contentType: 'application/pdf',
      },
    ];

    try {
      await emailDriver.send({
        to: cert.email,
        subject,
        text,
        html,
        attachments,
        messageId,
      });
      sentSucceeded = true;
    } catch (sendErr) {
      if (sendErr?.code === 'EAUTH' && !loggedAuthError) {
        loggedAuthError = true;
        console.error('Email authentication error: code=EAUTH');
      }

      const kind = classifyEmailError(sendErr);
      if (kind === 'rate_limited') {
        const deferrals = Number(job?.data?.rateLimitDeferrals || 0);
        if (job && deferrals < maxRateLimitDeferrals) {
          const nextDeferrals = deferrals + 1;
          await job.updateData({
            certificateId: job.data.certificateId,
            rateLimitDeferrals: nextDeferrals,
          });
          console.log(
            `Email rate limited for certificate ${cert.id}, backing off ${rateLimitBackoffMs}ms (deferral ${nextDeferrals}/${maxRateLimitDeferrals})`
          );
          if (typeof onRateLimit === 'function') {
            await onRateLimit(rateLimitBackoffMs);
          }
          throw Worker.RateLimitError();
        }
        // Cap reached: fall through and treat as an ordinary transient error
        throw sendErr;
      }
      if (kind === 'permanent') {
        const unrec = new UnrecoverableError('Email delivery rejected');
        unrec.code = sendErr?.code;
        unrec.responseCode = sendErr?.responseCode;
        throw unrec;
      }
      throw sendErr;
    }

    // If the 'sent' UPDATE affects 0 rows, treat as complete (do not resend).
    // If the UPDATE throws, let the job retry (at-least-once delivery).
    const sentRes = await pool.query(
      `UPDATE certificates
       SET status = 'sent', sent_at = NOW(), error = NULL, updated_at = NOW()
       WHERE id = $1 AND status = 'sending'`,
      [cert.id]
    );
    if (sentRes.rowCount === 0) {
      console.log(
        `Email sent for certificate ${cert.id}, but status update affected 0 rows; treating as complete`
      );
    }

    return { skipped: false, messageId };
  } catch (err) {
    if (isRateLimitError(err)) {
      throw err;
    }

    console.error(
      `Email job failed for certificate ${cert.id} (code=${err?.code ?? 'none'}, responseCode=${err?.responseCode ?? 'none'})`
    );

    if (!sentSucceeded && isFinalFailure(job, err)) {
      await pool.query(
        `UPDATE certificates
         SET status = 'failed', error = $2, updated_at = NOW()
         WHERE id = $1 AND status = 'sending'`,
        [cert.id, safeErrorMessage(err)]
      );
    }

    throw err;
  }
}
