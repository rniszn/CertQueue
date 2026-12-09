import { parse } from 'csv-parse/sync';

export const MAX_ROWS = 5000;

const EMAIL_REGEX = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const CONTROL_CHAR_REGEX = /[\x00-\x1F\x7F]/;

export class CsvValidationError extends Error {
  constructor(message, status = 400) {
    super(message);
    this.name = 'CsvValidationError';
    this.status = status;
  }
}

function countNewlines(fields) {
  let count = 0;
  for (const field of fields) {
    const matches = String(field).match(/\n/g);
    if (matches) {
      count += matches.length;
    }
  }
  return count;
}

function validateRow(record, nameIdx, emailIdx, headerCount, seenEmails) {
  const rawEmail = String(record[emailIdx] ?? '').trim().toLowerCase();

  if (record.length < headerCount) {
    return { email: rawEmail, reason: 'Row has too few columns' };
  }
  if (record.length > headerCount) {
    return { email: rawEmail, reason: 'Row has too many columns' };
  }

  const rawName = String(record[nameIdx] ?? '');
  if (CONTROL_CHAR_REGEX.test(rawName)) {
    return {
      email: rawEmail,
      reason: 'Name contains invalid control characters or line breaks',
    };
  }

  const name = rawName.trim().replace(/\s+/g, ' ');
  if (!name) {
    return { email: rawEmail, reason: 'Name is required' };
  }
  if (name.length > 100) {
    return { email: rawEmail, reason: 'Name exceeds 100 characters' };
  }

  if (!rawEmail) {
    return { email: '', reason: 'Email is required' };
  }
  if (/\s/.test(rawEmail)) {
    return { email: rawEmail, reason: 'Email must not contain whitespace' };
  }
  if (rawEmail.length > 254) {
    return { email: rawEmail, reason: 'Email exceeds 254 characters' };
  }
  if (!EMAIL_REGEX.test(rawEmail)) {
    return { email: rawEmail, reason: 'Invalid email format' };
  }

  if (seenEmails.has(rawEmail)) {
    return { email: rawEmail, reason: 'Duplicate email in CSV' };
  }

  seenEmails.add(rawEmail);
  return { valid: { name, email: rawEmail } };
}

/**
 * Pure CSV parser and validator.
 * Returns { total_rows, validRows, rejected } or throws CsvValidationError.
 */
export function parseAndValidateCsv(input) {
  const text = Buffer.isBuffer(input) ? input.toString('utf8') : String(input ?? '');
  const strippedBom = text.replace(/^\uFEFF/, '');
  if (!strippedBom.trim()) {
    throw new CsvValidationError('CSV file is empty', 400);
  }

  // Normalize CRLF/CR to LF so csv-parse info.lines never double-counts \r\n inside quotes.
  const normalized = strippedBom.replace(/\r\n/g, '\n').replace(/\r/g, '\n');

  let records;
  try {
    records = parse(normalized, {
      skip_empty_lines: true,
      relax_column_count: true,
      info: true,
    });
  } catch (err) {
    throw new CsvValidationError(`Unreadable CSV: ${err.message}`, 400);
  }

  if (records.length === 0) {
    throw new CsvValidationError('CSV file is empty', 400);
  }

  const headers = records[0].record.map((h) => String(h).trim().toLowerCase());
  const nameIdx = headers.indexOf('name');
  const emailIdx = headers.indexOf('email');

  if (nameIdx === -1 || emailIdx === -1) {
    throw new CsvValidationError('Missing required CSV headers: name and email', 400);
  }

  const dataRecords = records.slice(1);
  if (dataRecords.length === 0) {
    throw new CsvValidationError('CSV file contains no participant rows', 400);
  }
  if (dataRecords.length > MAX_ROWS) {
    throw new CsvValidationError(`CSV exceeds maximum of ${MAX_ROWS} data rows`, 413);
  }

  const validRows = [];
  const rejected = [];
  const seenEmails = new Set();

  for (const { record, info } of dataRecords) {
    const row = info.lines - countNewlines(record);
    const result = validateRow(record, nameIdx, emailIdx, headers.length, seenEmails);

    if (result.valid) {
      validRows.push(result.valid);
    } else {
      rejected.push({ row, email: result.email, reason: result.reason });
    }
  }

  return {
    total_rows: dataRecords.length,
    validRows,
    rejected,
  };
}
