const RATE_LIMIT_PATTERN = /\b(too many|rate|throttl\w*|quota|limit\w*)\b/i;

/**
 * Classifies an email delivery error as 'rate_limited', 'permanent', or 'transient'.
 * - 'rate_limited': 4xx/5xx SMTP response whose text matches rate/quota/throttling keywords.
 * - 'permanent': other 5xx SMTP responses.
 * - 'transient': 4xx non-rate errors, network errors, EAUTH, or unknown errors.
 */
export function classifyEmailError(err) {
  const code = err?.responseCode;
  if (typeof code === 'number' && code >= 400 && code < 600) {
    const responseText = String(err?.response || err?.message || '');
    if (RATE_LIMIT_PATTERN.test(responseText)) {
      return 'rate_limited';
    }
    if (code >= 500) {
      return 'permanent';
    }
  }
  return 'transient';
}
