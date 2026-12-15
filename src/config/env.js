import 'dotenv/config';

const REQUIRED_VARS = ['DATABASE_URL', 'REDIS_URL'];

function parseTrustProxy(raw) {
  if (raw === undefined || String(raw).trim() === '') {
    return false;
  }
  const trimmed = String(raw).trim().toLowerCase();
  if (trimmed === 'true') {
    return true;
  }
  if (trimmed === 'false') {
    return false;
  }
  if (/^(0|[1-9]\d*)$/.test(trimmed)) {
    const num = Number(trimmed);
    if (Number.isSafeInteger(num)) {
      return num;
    }
  }
  throw new Error('TRUST_PROXY must be true, false, or a non-negative integer');
}

function parsePositiveInt(env, key, defaultValue) {
  const raw = env[key];
  if (raw === undefined || String(raw).trim() === '') {
    return defaultValue;
  }
  const trimmed = String(raw).trim();
  if (!/^[1-9]\d*$/.test(trimmed)) {
    throw new Error(`${key} must be a positive integer`);
  }
  const num = Number(trimmed);
  if (!Number.isSafeInteger(num) || num <= 0) {
    throw new Error(`${key} must be a positive integer`);
  }
  return num;
}

/**
 * Validates and returns application configuration from environment variables.
 * Throws if any required variable or numeric setting is invalid.
 */
export function loadConfig(env = process.env, { requireAuth = true } = {}) {
  for (const key of REQUIRED_VARS) {
    if (!env[key] || !String(env[key]).trim()) {
      throw new Error(`Missing required environment variable: ${key}`);
    }
  }

  const config = Object.freeze({
    nodeEnv: env.NODE_ENV || 'development',
    port: Number(env.PORT) || 3000,
    databaseUrl: env.DATABASE_URL.trim(),
    databaseUrlTest: env.DATABASE_URL_TEST?.trim() || '',
    redisUrl: env.REDIS_URL.trim(),
    queuePrefix: env.QUEUE_PREFIX?.trim() || 'certqueue',
    storageDir: env.STORAGE_DIR?.trim() || './storage/pdfs',
    pdfWorkerConcurrency: parsePositiveInt(env, 'PDF_WORKER_CONCURRENCY', 4),
    basicAuthUser: env.BASIC_AUTH_USER?.trim() || '',
    basicAuthPass: env.BASIC_AUTH_PASS?.trim() || '',
    emailDriver: env.EMAIL_DRIVER?.trim() || 'mock',
    smtpHost: env.SMTP_HOST?.trim() || '',
    smtpPort: parsePositiveInt(env, 'SMTP_PORT', 2525),
    smtpUser: env.SMTP_USER?.trim() || '',
    smtpPass: env.SMTP_PASS?.trim() || '',
    emailFrom: env.EMAIL_FROM?.trim() || '',
    emailRateMax: parsePositiveInt(env, 'EMAIL_RATE_MAX', 1),
    emailRateDurationMs: parsePositiveInt(env, 'EMAIL_RATE_DURATION_MS', 1000),
    emailRateLimitBackoffMs: parsePositiveInt(
      env,
      'EMAIL_RATE_LIMIT_BACKOFF_MS',
      10000
    ),
    emailMaxRateLimitDeferrals: parsePositiveInt(
      env,
      'EMAIL_MAX_RATE_LIMIT_DEFERRALS',
      20
    ),
    emailWorkerConcurrency: parsePositiveInt(env, 'EMAIL_WORKER_CONCURRENCY', 2),
    recoveryIntervalMs: parsePositiveInt(env, 'RECOVERY_INTERVAL_MS', 60000),
    recoveryStaleAfterMs: parsePositiveInt(env, 'RECOVERY_STALE_AFTER_MS', 120000),
    recoveryRunBudgetMs: parsePositiveInt(env, 'RECOVERY_RUN_BUDGET_MS', 30000),
    trustProxy: parseTrustProxy(env.TRUST_PROXY),
  });

  if (
    requireAuth &&
    config.nodeEnv === 'production' &&
    (!config.basicAuthUser ||
      !config.basicAuthPass ||
      config.basicAuthPass === 'changeme')
  ) {
    throw new Error(
      'BASIC_AUTH_USER and a non-default BASIC_AUTH_PASS must be set when NODE_ENV=production'
    );
  }

  return config;
}

/**
 * Validates required SMTP configuration when EMAIL_DRIVER=smtp.
 */
export function validateSmtpConfig(config, env = process.env) {
  const required = [
    ['SMTP_HOST', config.smtpHost],
    ['SMTP_PORT', env.SMTP_PORT !== undefined ? config.smtpPort : config.smtpPort],
    ['SMTP_USER', config.smtpUser],
    ['SMTP_PASS', config.smtpPass],
    ['EMAIL_FROM', config.emailFrom],
  ];
  const missing = required
    .filter(([, val]) => !val || String(val).trim() === '')
    .map(([key]) => key);

  if (missing.length > 0) {
    throw new Error(
      `Missing required SMTP environment variables for EMAIL_DRIVER=smtp: ${missing.join(', ')}`
    );
  }
}
