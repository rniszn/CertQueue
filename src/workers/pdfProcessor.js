import { UnrecoverableError } from 'bullmq';
import {
  UNSUPPORTED_CHAR_MESSAGE,
  generateCertificatePdf,
  isValidPdfFile,
  resolveCertificatePaths,
  validateLatin1Text,
} from '../services/pdfGenerator.js';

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

/**
 * Returns only fixed, known error messages so raw library/DB errors (which may contain
 * participant names, emails, or absolute paths) are never stored in PostgreSQL.
 */
function safeErrorMessage(err) {
  switch (err?.message) {
    case UNSUPPORTED_CHAR_MESSAGE:
      return UNSUPPORTED_CHAR_MESSAGE;
    case 'Certificate record not found':
      return 'Certificate record not found';
    case 'Event record not found':
      return 'Event record not found';
    case 'Invalid certificate storage path':
      return 'Invalid certificate storage path';
    default:
      return 'PDF generation failed';
  }
}

/**
 * Processes a single PDF generation job for certificateId.
 */
export async function processPdfJob(
  certificateId,
  { pool, storageDir, generatePdf = generateCertificatePdf },
  job = null
) {
  const claimRes = await pool.query(
    `UPDATE certificates
     SET status = 'generating', updated_at = NOW()
     WHERE id = $1 AND status IN ('pending', 'queued', 'generating')
     RETURNING id, event_id, name`,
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
    console.log(
      `PDF job no-op for certificate ${certificateId}: current status is ${status}`
    );
    return { skipped: true, status };
  }

  const cert = claimRes.rows[0];

  try {
    const eventRes = await pool.query(
      'SELECT name, event_date FROM events WHERE id = $1',
      [cert.event_id]
    );
    if (eventRes.rowCount === 0) {
      throw new UnrecoverableError('Event record not found');
    }
    const event = eventRes.rows[0];

    validateLatin1Text(cert.name);
    validateLatin1Text(event.name);

    const { absPath, relPath } = resolveCertificatePaths(
      storageDir,
      cert.event_id,
      cert.id
    );

    const alreadyValid = await isValidPdfFile(absPath);
    if (!alreadyValid) {
      await generatePdf({
        name: cert.name,
        eventName: event.name,
        eventDate: event.event_date,
        certificateNumber: `CQ-${cert.event_id}-${cert.id}`,
        outputPath: absPath,
      });
    }

    await pool.query(
      `UPDATE certificates
       SET status = 'generated', pdf_path = $2, error = NULL, updated_at = NOW()
       WHERE id = $1 AND status = 'generating'`,
      [cert.id, relPath]
    );

    return { skipped: false, reused: alreadyValid, pdfPath: relPath };
  } catch (err) {
    console.error(
      `PDF job failed for certificate ${cert.id} (event ${cert.event_id}):`,
      err
    );

    if (isFinalFailure(job, err)) {
      await pool.query(
        `UPDATE certificates
         SET status = 'failed', error = $2, updated_at = NOW()
         WHERE id = $1 AND status = 'generating'`,
        [cert.id, safeErrorMessage(err)]
      );
    }

    throw err;
  }
}
