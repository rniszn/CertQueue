import path from 'node:path';
import express from 'express';
import multer from 'multer';
import { CsvValidationError, parseAndValidateCsv } from '../services/csvValidator.js';
import { ALL_STATUSES, RETRYABLE_ERRORS } from '../queue/constants.js';

const MAX_EVENT_ID = 2147483647;
const MAX_FILE_SIZE_BYTES = 2 * 1024 * 1024;
const ALLOWED_MIME_TYPES = new Set([
  'text/csv',
  'application/csv',
  'application/vnd.ms-excel',
]);

function parseEventId(rawId) {
  if (!/^[1-9]\d*$/.test(String(rawId))) {
    return null;
  }
  const id = Number(rawId);
  if (!Number.isSafeInteger(id) || id > MAX_EVENT_ID) {
    return null;
  }
  return id;
}

function isValidDateString(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    return false;
  }
  const [year, month, day] = value.split('-').map(Number);
  const date = new Date(Date.UTC(year, month - 1, day));
  return (
    date.getUTCFullYear() === year &&
    date.getUTCMonth() === month - 1 &&
    date.getUTCDate() === day
  );
}

const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: MAX_FILE_SIZE_BYTES },
  fileFilter(_req, file, cb) {
    const ext = path.extname(file.originalname || '').toLowerCase();
    const mime = (file.mimetype || '').toLowerCase();
    if (ext === '.csv' || ALLOWED_MIME_TYPES.has(mime)) {
      cb(null, true);
    } else {
      cb(new CsvValidationError('Only CSV files are allowed', 400));
    }
  },
});

/**
 * Creates Express router for /events endpoints.
 */
export function createEventsRouter({ pool, producer = null }) {
  const router = express.Router();

  router.post('/', async (req, res, next) => {
    try {
      const rawName = req.body?.name;
      const eventDate = req.body?.event_date;

      if (typeof rawName !== 'string' || !rawName.trim()) {
        return res.status(400).json({ error: 'Event name is required' });
      }
      const name = rawName.trim();
      if (name.length > 120) {
        return res
          .status(400)
          .json({ error: 'Event name must be 120 characters or fewer' });
      }
      if (!isValidDateString(eventDate)) {
        return res
          .status(400)
          .json({ error: 'event_date must be a valid YYYY-MM-DD date' });
      }

      const {
        rows: [event],
      } = await pool.query(
        'INSERT INTO events (name, event_date) VALUES ($1, $2) RETURNING id, name, event_date, created_at',
        [name, eventDate]
      );

      return res.status(201).json(event);
    } catch (err) {
      return next(err);
    }
  });

  async function ensureEventExists(req, res, next) {
    try {
      const eventId = parseEventId(req.params.id);
      if (!eventId) {
        return res.status(400).json({ error: 'Invalid event id' });
      }

      const { rowCount } = await pool.query('SELECT 1 FROM events WHERE id = $1', [
        eventId,
      ]);
      if (rowCount === 0) {
        return res.status(404).json({ error: 'Event not found' });
      }

      req.eventId = eventId;
      return next();
    } catch (err) {
      return next(err);
    }
  }

  router.post(
    '/:id/upload',
    upload.single('file'),
    ensureEventExists,
    async (req, res, next) => {
      try {
        if (!req.file) {
          return res
            .status(400)
            .json({ error: 'CSV file is required under field "file"' });
        }

        const { total_rows, validRows, rejected } = parseAndValidateCsv(
          req.file.buffer
        );

        let accepted = 0;
        if (validRows.length > 0) {
          const eventIds = validRows.map(() => req.eventId);
          const names = validRows.map((row) => row.name);
          const emails = validRows.map((row) => row.email);
          const statuses = validRows.map(() => 'pending');

          const client = await pool.connect();
          try {
            await client.query('BEGIN');
            const result = await client.query(
              `INSERT INTO certificates (event_id, name, email, status)
               SELECT * FROM unnest($1::int[], $2::text[], $3::text[], $4::text[])
               ON CONFLICT (event_id, email) DO NOTHING
               RETURNING email`,
              [eventIds, names, emails, statuses]
            );
            await client.query('COMMIT');
            accepted = result.rowCount;
          } catch (err) {
            await client.query('ROLLBACK');
            throw err;
          } finally {
            client.release();
          }
        }

        let enqueueResult = { enqueued: 0, enqueue_failed: false };
        if (producer) {
          try {
            enqueueResult = await producer.enqueuePending(req.eventId);
          } catch (err) {
            console.error('Failed to enqueue pending certificates:', err);
            enqueueResult = { enqueued: 0, enqueue_failed: true };
          }
        }

        return res.status(200).json({
          event_id: req.eventId,
          total_rows,
          accepted,
          skipped_existing: validRows.length - accepted,
          rejected,
          enqueued: enqueueResult.enqueued,
          enqueue_failed: enqueueResult.enqueue_failed,
        });
      } catch (err) {
        return next(err);
      }
    }
  );

  router.get('/:id/progress', ensureEventExists, async (req, res, next) => {
    try {
      const { rows } = await pool.query(
        `SELECT status, COUNT(*)::int AS count
         FROM certificates
         WHERE event_id = $1
         GROUP BY status`,
        [req.eventId]
      );

      const counts = {};
      for (const status of ALL_STATUSES) {
        counts[status] = 0;
      }

      let total = 0;
      for (const row of rows) {
        counts[row.status] = row.count;
        total += row.count;
      }

      return res.status(200).json({
        event_id: req.eventId,
        total,
        counts,
      });
    } catch (err) {
      return next(err);
    }
  });

  router.post('/:id/retry-failed', ensureEventExists, async (req, res, next) => {
    try {
      const {
        rows: [ineligibleRow],
      } = await pool.query(
        `SELECT COUNT(*)::int AS count
         FROM certificates
         WHERE event_id = $1
           AND status = 'failed'
           AND (error IS NULL OR error <> ALL($2::text[]))`,
        [req.eventId, RETRYABLE_ERRORS]
      );

      const { rows: resetRows } = await pool.query(
        `UPDATE certificates
         SET status = 'pending', error = NULL, updated_at = NOW()
         WHERE event_id = $1
           AND status = 'failed'
           AND error = ANY($2::text[])
         RETURNING id`,
        [req.eventId, RETRYABLE_ERRORS]
      );

      const resetIds = resetRows.map((row) => row.id);
      let enqueued = 0;
      let enqueueFailed = false;

      if (producer && resetIds.length > 0) {
        try {
          for (let i = 0; i < resetIds.length; i += 50) {
            const batch = resetIds.slice(i, i + 50);
            await Promise.all(
              batch.map((id) => producer.removeJobsForCertificate(id))
            );
          }
          const enqueueResult = await producer.enqueuePending(req.eventId);
          enqueued = enqueueResult.enqueued;
          enqueueFailed = Boolean(enqueueResult.enqueue_failed);
        } catch (err) {
          enqueued = 0;
          enqueueFailed = true;
          console.error(
            `Retry-failed enqueue error for event ${req.eventId} (code=${err?.code ?? 'none'})`
          );
        }
      }

      return res.status(200).json({
        reset: resetIds.length,
        skipped_ineligible: ineligibleRow.count,
        enqueued,
        enqueue_failed: enqueueFailed,
      });
    } catch (err) {
      return next(err);
    }
  });

  return router;
}
