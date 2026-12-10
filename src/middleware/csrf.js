/**
 * CSRF defence for Basic Auth: requires X-CertQueue-Client: 1 on all mutating
 * (non-GET/HEAD) requests so cross-site forms/requests cannot trigger actions.
 */
export function requireClientHeader(req, res, next) {
  if (req.method === 'GET' || req.method === 'HEAD') {
    return next();
  }

  if (req.get('X-CertQueue-Client') === '1') {
    return next();
  }

  return res.status(403).json({
    error: 'Missing required X-CertQueue-Client header',
  });
}
