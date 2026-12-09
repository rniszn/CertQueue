const RATE_LIMIT_PATTERN = /too many|rate|throttl|quota|limit/i;

/**
 * Classifies an email delivery error as 'permanent' or 'transient'.
 * Permanent only for 5xx SMTP responses that are not rate/quota throttling.
 */
export function classifyEmailError(err) {
  const code = err?.responseCode;
  if (typeof code === 'number' && code >= 500 && code < 600) {
    const responseText = String(err?.response || err?.message || '');
    if (RATE_LIMIT_PATTERN.test(responseText)) {
      return 'transient';
    }
    return 'permanent';
  }
  return 'transient';
}
