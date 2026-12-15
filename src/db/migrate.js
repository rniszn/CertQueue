import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadConfig } from '../config/env.js';
import { createPool } from './pool.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const MIGRATIONS_DIR = path.join(__dirname, 'migrations');

/**
 * Runs all pending .sql migrations in lexical order against the target database.
 * Tracks applied filenames in schema_migrations so repeat runs are idempotent.
 */
export async function runMigrations(connectionString) {
  const pool = createPool(connectionString);
  const applied = [];

  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const files = (await fs.readdir(MIGRATIONS_DIR))
      .filter((name) => name.endsWith('.sql'))
      .sort();

    const { rows } = await pool.query('SELECT filename FROM schema_migrations');
    const alreadyApplied = new Set(rows.map((row) => row.filename));

    for (const filename of files) {
      if (alreadyApplied.has(filename)) {
        continue;
      }

      const sql = await fs.readFile(path.join(MIGRATIONS_DIR, filename), 'utf8');
      const client = await pool.connect();

      try {
        await client.query('BEGIN');
        await client.query(sql);
        await client.query(
          'INSERT INTO schema_migrations (filename) VALUES ($1)',
          [filename]
        );
        await client.query('COMMIT');
        applied.push(filename);
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      } finally {
        client.release();
      }
    }

    return applied;
  } finally {
    await pool.end();
  }
}

const isCli =
  process.argv[1] && path.resolve(process.argv[1]) === path.resolve(__filename);

if (isCli) {
  const config = loadConfig(process.env, { requireAuth: false });
  const useTestDb = process.argv.includes('--test');
  const targetUrl = useTestDb ? config.databaseUrlTest : config.databaseUrl;

  if (!targetUrl) {
    console.error('Missing target database URL (set DATABASE_URL or DATABASE_URL_TEST).');
    process.exit(1);
  }

  runMigrations(targetUrl)
    .then((applied) => {
      const label = useTestDb ? 'test' : 'development';
      if (applied.length === 0) {
        console.log(`Migrations up to date (${label} DB).`);
      } else {
        console.log(`Applied migrations (${label} DB): ${applied.join(', ')}`);
      }
    })
    .catch((err) => {
      console.error('Migration failed:', err);
      process.exit(1);
    });
}
