import crypto from 'node:crypto';
import fsSync from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import PDFDocument from 'pdfkit';
import { UnrecoverableError } from 'bullmq';

const MONTHS = [
  'January',
  'February',
  'March',
  'April',
  'May',
  'June',
  'July',
  'August',
  'September',
  'October',
  'November',
  'December',
];

export const UNSUPPORTED_CHAR_MESSAGE =
  'Name contains characters the certificate font cannot render';

/**
 * Built-in PDFKit fonts only support printable ASCII (0x20-0x7E) and Latin-1 (0xA0-0xFF).
 */
export function validateLatin1Text(text) {
  for (const ch of String(text)) {
    const code = ch.codePointAt(0);
    const isAscii = code >= 0x20 && code <= 0x7e;
    const isLatin1 = code >= 0xa0 && code <= 0xff;
    if (!isAscii && !isLatin1) {
      throw new UnrecoverableError(UNSUPPORTED_CHAR_MESSAGE);
    }
  }
}

/**
 * Formats "YYYY-MM-DD" as "9 December 2026" without timezone-dependent Date parsing.
 */
export function formatCertificateDate(yyyyMmDd) {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(yyyyMmDd));
  if (!match) {
    return String(yyyyMmDd);
  }
  const year = Number(match[1]);
  const monthIdx = Number(match[2]) - 1;
  const day = Number(match[3]);
  const monthName = MONTHS[monthIdx] || match[2];
  return `${day} ${monthName} ${year}`;
}

/**
 * Resolves the absolute OS path and forward-slash relative DB path inside STORAGE_DIR.
 * Prevents path traversal outside STORAGE_DIR.
 */
export function resolveCertificatePaths(storageDir, eventId, certificateId) {
  const evId = Number(eventId);
  const certId = Number(certificateId);
  if (
    !Number.isSafeInteger(evId) ||
    evId <= 0 ||
    !Number.isSafeInteger(certId) ||
    certId <= 0
  ) {
    throw new UnrecoverableError('Invalid certificate storage path');
  }

  const absRoot = path.resolve(storageDir);
  const absPath = path.resolve(absRoot, String(evId), `${certId}.pdf`);
  if (!absPath.startsWith(absRoot + path.sep)) {
    throw new UnrecoverableError('Invalid certificate storage path');
  }

  const relPath = path.posix.join(String(evId), `${certId}.pdf`);
  return { absPath, relPath };
}

/**
 * Checks that a PDF file exists, is non-empty, starts with %PDF-, and ends with %%EOF
 * (ignoring trailing whitespace).
 */
export async function isValidPdfFile(filePath) {
  let handle;
  try {
    const stat = await fs.stat(filePath);
    if (stat.size < 10) {
      return false;
    }

    handle = await fs.open(filePath, 'r');
    const headBuf = Buffer.alloc(5);
    await handle.read(headBuf, 0, 5, 0);
    if (headBuf.toString('ascii') !== '%PDF-') {
      return false;
    }

    const tailLen = Math.min(64, stat.size);
    const tailBuf = Buffer.alloc(tailLen);
    await handle.read(tailBuf, 0, tailLen, stat.size - tailLen);
    return tailBuf.toString('ascii').trimEnd().endsWith('%%EOF');
  } catch {
    return false;
  } finally {
    if (handle) {
      await handle.close().catch(() => {});
    }
  }
}

function fitFontSize(doc, text, fontName, startSize, minSize, maxWidth) {
  let size = startSize;
  doc.font(fontName).fontSize(size);
  while (size > minSize && doc.widthOfString(text) > maxWidth) {
    size -= 1;
    doc.fontSize(size);
  }
  return size;
}

/**
 * Generates a 1-page A4 landscape PDF certificate atomically via temp file + rename.
 */
export async function generateCertificatePdf({
  name,
  eventName,
  eventDate,
  certificateNumber,
  outputPath,
}) {
  await fs.mkdir(path.dirname(outputPath), { recursive: true });

  const tmpPath = `${outputPath}.tmp.${process.pid}.${crypto.randomBytes(6).toString('hex')}`;
  const doc = new PDFDocument({
    size: 'A4',
    layout: 'landscape',
    margin: 40,
    info: {
      Title: `Certificate of Participation - ${certificateNumber}`,
      Author: 'CertQueue',
    },
  });
  const writeStream = fsSync.createWriteStream(tmpPath);

  try {
    const finished = new Promise((resolve, reject) => {
      writeStream.once('finish', resolve);
      writeStream.once('error', reject);
      doc.once('error', reject);
    });

    doc.pipe(writeStream);

    const { width, height } = doc.page;
    const maxTextWidth = width - 140;

    // Decorative double border
    doc
      .lineWidth(3)
      .strokeColor('#1e3a5f')
      .rect(28, 28, width - 56, height - 56)
      .stroke();
    doc
      .lineWidth(1)
      .strokeColor('#c59b27')
      .rect(36, 36, width - 72, height - 72)
      .stroke();

    // Title
    doc
      .fillColor('#1e3a5f')
      .font('Helvetica-Bold')
      .fontSize(32)
      .text('Certificate of Participation', 70, 95, {
        width: maxTextWidth,
        align: 'center',
      });

    // Subtitle
    doc
      .fillColor('#444444')
      .font('Helvetica')
      .fontSize(16)
      .text('This is to certify that', 70, 165, {
        width: maxTextWidth,
        align: 'center',
      });

    // Participant name (dynamically sized to stay on 1 line / 1 page)
    const nameFontSize = fitFontSize(
      doc,
      name,
      'Helvetica-Bold',
      36,
      7,
      maxTextWidth
    );
    doc
      .fillColor('#111111')
      .font('Helvetica-Bold')
      .fontSize(nameFontSize)
      .text(name, 70, 215, {
        width: maxTextWidth,
        align: 'center',
        lineBreak: false,
      });

    // Divider line under name
    doc
      .lineWidth(1)
      .strokeColor('#c59b27')
      .moveTo(width / 2 - 160, 268)
      .lineTo(width / 2 + 160, 268)
      .stroke();

    // Participation text
    doc
      .fillColor('#444444')
      .font('Helvetica')
      .fontSize(16)
      .text('has participated in', 70, 290, {
        width: maxTextWidth,
        align: 'center',
      });

    // Event name (fit or wrap cleanly within 1 page)
    const eventFontSize = fitFontSize(
      doc,
      eventName,
      'Helvetica-Bold',
      24,
      14,
      maxTextWidth
    );
    doc
      .fillColor('#1e3a5f')
      .font('Helvetica-Bold')
      .fontSize(eventFontSize)
      .text(eventName, 70, 330, {
        width: maxTextWidth,
        align: 'center',
      });

    // Event date
    doc
      .fillColor('#333333')
      .font('Helvetica')
      .fontSize(15)
      .text(`held on ${formatCertificateDate(eventDate)}`, 70, 415, {
        width: maxTextWidth,
        align: 'center',
      });

    // Certificate number footer
    doc
      .fillColor('#666666')
      .font('Helvetica')
      .fontSize(10)
      .text(`Certificate ID: ${certificateNumber}`, 70, height - 68, {
        width: maxTextWidth,
        align: 'center',
        lineBreak: false,
      });

    doc.end();
    await finished;

    try {
      await fs.rename(tmpPath, outputPath);
    } catch (renameErr) {
      if (
        ['EPERM', 'EEXIST', 'EBUSY'].includes(renameErr?.code) &&
        (await isValidPdfFile(outputPath))
      ) {
        await fs.unlink(tmpPath).catch(() => {});
        return;
      }
      throw renameErr;
    }
  } catch (err) {
    writeStream.destroy();
    await fs.unlink(tmpPath).catch(() => {});
    throw err;
  }
}
