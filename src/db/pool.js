import pg from 'pg';

const { Pool } = pg;

/**
 * Creates a PostgreSQL connection pool for the given connection string.
 */
export function createPool(connectionString) {
  return new Pool({ connectionString });
}

/**
 * Verifies PostgreSQL connectivity with a lightweight query.
 */
export async function checkDbHealth(pool) {
  await pool.query('SELECT 1');
  return true;
}
