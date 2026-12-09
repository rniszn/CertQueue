import { validateSmtpConfig } from '../config/env.js';
import { createMockEmailDriver } from './mockDriver.js';
import { createSmtpEmailDriver } from './smtpDriver.js';

/**
 * Selects and constructs the configured email driver ('mock' or 'smtp').
 */
export function createEmailDriver(config, env = process.env) {
  if (config.emailDriver === 'mock') {
    return createMockEmailDriver();
  }
  if (config.emailDriver === 'smtp') {
    validateSmtpConfig(config, env);
    return createSmtpEmailDriver({
      host: config.smtpHost,
      port: config.smtpPort,
      user: config.smtpUser,
      pass: config.smtpPass,
      from: config.emailFrom,
    });
  }
  throw new Error(`Unsupported EMAIL_DRIVER: ${config.emailDriver}`);
}
