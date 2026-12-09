import 'dotenv/config';

const REQUIRED_VARS = ['DATABASE_URL', 'REDIS_URL'];

/**
 * Validates and returns application configuration from environment variables.
 * Throws if any required variable is missing.
 */
export function loadConfig(env = process.env) {
  for (const key of REQUIRED_VARS) {
    if (!env[key] || !String(env[key]).trim()) {
      throw new Error(`Missing required environment variable: ${key}`);
    }
  }

  return Object.freeze({
    nodeEnv: env.NODE_ENV || 'development',
    port: Number(env.PORT) || 3000,
    databaseUrl: env.DATABASE_URL.trim(),
    databaseUrlTest: env.DATABASE_URL_TEST?.trim() || '',
    redisUrl: env.REDIS_URL.trim(),
    queuePrefix: env.QUEUE_PREFIX?.trim() || 'certqueue',
    storageDir: env.STORAGE_DIR?.trim() || './storage/pdfs',
    pdfWorkerConcurrency: Math.max(1, Number(env.PDF_WORKER_CONCURRENCY) || 4),
    basicAuthUser: env.BASIC_AUTH_USER?.trim() || '',
    basicAuthPass: env.BASIC_AUTH_PASS?.trim() || '',
    emailDriver: env.EMAIL_DRIVER?.trim() || 'mailtrap',
  });
}
