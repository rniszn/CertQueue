import fs from 'node:fs';
import { pipeline } from 'node:stream';
import express from 'express';
import { isValidPdfFile } from '../services/pdfGenerator.js';
import { resolveSafePdfPath } from '../services/pathGuard.js';

const MAX_PG_INT = 2147483647;

function parseCertificateId(raw) {
  if (!/^[1-9]\d*$/.test(String(raw ?? ''))) {
    return null;
  }
  const num = Number(raw);
  if (!Number.isSafeInteger(num) || num < 1 || num > MAX_PG_INT) {
    return null;
  }
  return num;
}

/**
 * Creates the /certificates router for downloading generated PDFs safely.
 */
export function createCertificatesRouter({ pool, storageDir }) {
  const router = express.Router();

  router.get('/:id/pdf', async (req, res, next) => {
    const certificateId = parseCertificateId(req.params.id);
    if (certificateId === null) {
      return res.status(400).json({ error: 'Invalid certificate id' });
    }

    try {
      const {
        rows: [cert],
      } = await pool.query(
        'SELECT id, pdf_path FROM certificates WHERE id = $1',
        [certificateId]
      );

      if (!cert || !cert.pdf_path) {
        return res.status(404).json({ error: 'Certificate PDF not found' });
      }

      const absPdfPath = resolveSafePdfPath(storageDir, cert.pdf_path);
      if (!absPdfPath) {
        return res.status(404).json({ error: 'Certificate PDF not found' });
      }

      if (!(await isValidPdfFile(absPdfPath))) {
        return res.status(404).json({ error: 'Certificate PDF not found' });
      }

      res.setHeader('Content-Type', 'application/pdf');
      res.setHeader(
        'Content-Disposition',
        `attachment; filename="certificate-${certificateId}.pdf"`
      );

      const stream = fs.createReadStream(absPdfPath);
      return pipeline(stream, res, (err) => {
        if (!err) return;
        if (!res.headersSent) {
          next(err);
        } else {
          res.destroy(err);
        }
      });
    } catch (err) {
      return next(err);
    }
  });

  return router;
}
