const APP_CSP = [
  "default-src 'self'",
  "script-src 'self'",
  "style-src 'self'",
  "img-src 'self'",
  "object-src 'none'",
  "base-uri 'self'",
  "frame-ancestors 'none'",
].join('; ');

const ADMIN_CSP = [
  "default-src 'self'",
  "script-src 'self' 'unsafe-inline'",
  "style-src 'self' 'unsafe-inline'",
  "img-src 'self' data:",
  "font-src 'self' data:",
  "object-src 'none'",
  "base-uri 'self'",
  "frame-ancestors 'none'",
].join('; ');

/**
 * Sets baseline security headers (CSP, X-Content-Type-Options, Referrer-Policy, X-Frame-Options).
 */
export function securityHeaders(_req, res, next) {
  res.setHeader('Content-Security-Policy', APP_CSP);
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-Frame-Options', 'DENY');
  next();
}

/**
 * Relaxes CSP under /admin so bull-board's bundled inline scripts/styles and data icons work.
 */
export function adminSecurityHeaders(_req, res, next) {
  res.setHeader('Content-Security-Policy', ADMIN_CSP);
  next();
}

/**
 * Prevents caching of dynamic API and certificate responses.
 */
export function noStoreHeaders(_req, res, next) {
  res.setHeader('Cache-Control', 'no-store');
  next();
}
