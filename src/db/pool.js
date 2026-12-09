import pg from 'pg';

const { Pool, types } = pg;

// Return PostgreSQL DATE (OID 1082) as raw "YYYY-MM-DD" strings to avoid timezone shifts.
types.setTypeParser(1082, (val) => val);

/**
 * Creates a PostgreSQL connection pool for the given connection string.
 */
export function createPool(connectionString) {
  return new Pool({ connectionString });
}

/**
 * Verifies PostgreSQL connectivity with a lightweight query and timeout.
 */
export async function checkDbHealth(pool, timeoutMs = 2000) {
  let timer;
  try {
    await Promise.race([
      pool.query('SELECT 1'),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error('Postgres health timeout')), timeoutMs);
      }),
    ]);
    return true;
  } finally {
    clearTimeout(timer);
  }
}
