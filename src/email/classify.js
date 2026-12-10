const RATE_LIMIT_4XX_PATTERN = /\b(too many|rate|throttl\w*|quota|limit\w*)\b/i;
const RATE_LIMIT_5XX_PATTERN = /\b(too many|rate|throttl\w*)\b/i;

/**
 * Classifies an email delivery error as 'rate_limited', 'permanent', or 'transient'.
 * - 4xx: 'rate_limited' if text matches rate/quota/limit keywords, else 'transient'.
 * - 5xx: 'rate_limited' only if text matches server burst throttling keywords, else 'permanent'.
 * - Everything else (network, EAUTH, plain Error): 'transient'.
 */
export function classifyEmailError(err) {
  const code = err?.responseCode;
  const responseText = String(err?.response || err?.message || '');

  if (typeof code === 'number' && code >= 400 && code < 500) {
    return RATE_LIMIT_4XX_PATTERN.test(responseText) ? 'rate_limited' : 'transient';
  }
  if (typeof code === 'number' && code >= 500 && code < 600) {
    return RATE_LIMIT_5XX_PATTERN.test(responseText) ? 'rate_limited' : 'permanent';
  }
  return 'transient';
}
