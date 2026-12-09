import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, it, expect } from 'vitest';
import {
  CsvValidationError,
  MAX_ROWS,
  parseAndValidateCsv,
} from '../src/services/csvValidator.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FIXTURES_DIR = path.join(__dirname, 'fixtures');

describe('M2 CSV Validator (unit)', () => {
  it('parses BOM, CRLF, case-insensitive headers, extra columns, and quoted commas', async () => {
    const buf = await fs.readFile(path.join(FIXTURES_DIR, 'bom-crlf-quoted.csv'));
    const result = parseAndValidateCsv(buf);

    expect(result.total_rows).toBe(2);
    expect(result.rejected).toEqual([]);
    expect(result.validRows).toEqual([
      { name: 'Rao, Asha', email: 'asha.rao@example.com' },
      { name: 'Kumar, Vikram', email: 'vikram@example.com' },
    ]);
  });

  it('rejects bad rows, too-few/too-many columns, and in-file duplicates while keeping valid rows', async () => {
    const buf = await fs.readFile(path.join(FIXTURES_DIR, 'mixed-participants.csv'));
    const result = parseAndValidateCsv(buf);

    expect(result.total_rows).toBe(6);
    expect(result.validRows).toEqual([
      { name: 'Asha Rao', email: 'asha@example.com' },
      { name: 'Valid User', email: 'valid.user@example.com' },
    ]);
    expect(result.rejected).toEqual([
      { row: 3, email: 'missing-name@example.com', reason: 'Name is required' },
      { row: 4, email: 'not-an-email', reason: 'Invalid email format' },
      { row: 5, email: 'asha@example.com', reason: 'Duplicate email in CSV' },
      { row: 6, email: '', reason: 'Row has too few columns' },
    ]);
  });

  it('reports exact starting line numbers when a quoted field contains a line break', async () => {
    const buf = await fs.readFile(path.join(FIXTURES_DIR, 'multiline-quoted.csv'));
    const result = parseAndValidateCsv(buf);

    expect(result.total_rows).toBe(3);
    expect(result.validRows).toEqual([
      { name: 'Carol', email: 'carol@example.com' },
    ]);
    expect(result.rejected).toEqual([
      {
        row: 2,
        email: 'alice@example.com',
        reason: 'Name contains invalid control characters or line breaks',
      },
      {
        row: 4,
        email: 'bad-email',
        reason: 'Invalid email format',
      },
    ]);
  });

  it('reports exact starting line numbers for in-code CRLF CSV with quoted line break', () => {
    const csv =
      'name,email\r\n"Alice\r\nSmith",alice@example.com\r\nBob,bad-email\r\nCarol,carol@example.com\r\n';
    const result = parseAndValidateCsv(csv);

    expect(result.total_rows).toBe(3);
    expect(result.validRows).toEqual([
      { name: 'Carol', email: 'carol@example.com' },
    ]);
    expect(result.rejected.map((r) => r.row)).toEqual([2, 4]);
  });

  it('rejects rows with too many columns, control chars, whitespace in email, and overlong fields', () => {
    const longName = 'A'.repeat(101);
    const longEmail = `${'a'.repeat(245)}@example.com`;
    const csv = [
      'name,email',
      'Extra,Col,extra@example.com',
      `Tab\tName,tab@example.com`,
      'Space Email,bad email@example.com',
      `${longName},longname@example.com`,
      `Long Email,${longEmail}`,
      'Good Name,good@example.com',
    ].join('\n');

    const result = parseAndValidateCsv(csv);
    expect(result.validRows).toEqual([
      { name: 'Good Name', email: 'good@example.com' },
    ]);
    expect(result.rejected.map((r) => [r.row, r.reason])).toEqual([
      [2, 'Row has too many columns'],
      [3, 'Name contains invalid control characters or line breaks'],
      [4, 'Email must not contain whitespace'],
      [5, 'Name exceeds 100 characters'],
      [6, 'Email exceeds 254 characters'],
    ]);
  });

  it('throws 400 on missing headers, empty CSV, or broken quotes', async () => {
    const missingHeaders = await fs.readFile(
      path.join(FIXTURES_DIR, 'missing-headers.csv')
    );
    expect(() => parseAndValidateCsv(missingHeaders)).toThrowError(
      CsvValidationError
    );
    expect(() => parseAndValidateCsv('   \n  ')).toThrowError(
      'CSV file is empty'
    );
    expect(() => parseAndValidateCsv('name,email\n"unclosed,a@b.com')).toThrowError(
      /Unreadable CSV/
    );
  });

  it('throws 413 when data rows exceed 5000', () => {
    const rows = ['name,email'];
    for (let i = 1; i <= MAX_ROWS + 1; i++) {
      rows.push(`User ${i},user${i}@example.com`);
    }
    try {
      parseAndValidateCsv(rows.join('\n'));
      expect.fail('Expected CsvValidationError');
    } catch (err) {
      expect(err).toBeInstanceOf(CsvValidationError);
      expect(err.status).toBe(413);
    }
  });
});
