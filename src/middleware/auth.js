import crypto from 'node:crypto';

function sha256(value) {
  return crypto.createHash('sha256').update(String(value), 'utf8').digest();
}

function parseBasicHeader(headerValue) {
  if (typeof headerValue !== 'string' || !headerValue.startsWith('Basic ')) {
    return null;
  }
  const encoded = headerValue.slice(6).trim();
  if (!encoded) {
    return null;
  }
  let decoded;
  try {
    decoded = Buffer.from(encoded, 'base64').toString('utf8');
  } catch {
    return null;
  }
  const colonIdx = decoded.indexOf(':');
  if (colonIdx === -1) {
    return null;
  }
  return {
    user: decoded.slice(0, colonIdx),
    pass: decoded.slice(colonIdx + 1),
  };
}

/**
 * Creates HTTP Basic Auth middleware using timing-safe hash comparisons
 * and a per-IP failed-attempt throttle (10 failures/minute -> 429).
 */
export function createBasicAuth({
  user,
  pass,
  maxFailures = 10,
  windowMs = 60000,
  maxTrackedIps = 1000,
  failuresByIp = new Map(),
  now = () => Date.now(),
}) {
  if (!user || !pass) {
    throw new Error('Basic auth requires non-empty user and pass');
  }

  const expectedUserHash = sha256(user);
  const expectedPassHash = sha256(pass);

  return function basicAuth(req, res, next) {
    const ip = req.ip || req.socket?.remoteAddress || 'unknown';
    const current = now();

    if (failuresByIp.size > maxTrackedIps) {
      for (const [trackedIp, trackedEntry] of failuresByIp) {
        if (current >= trackedEntry.resetAt) {
          failuresByIp.delete(trackedIp);
        }
      }
    }

    let entry = failuresByIp.get(ip);

    if (entry && current >= entry.resetAt) {
      failuresByIp.delete(ip);
      entry = undefined;
    }

    if (entry && entry.count >= maxFailures) {
      const retryAfter = Math.max(1, Math.ceil((entry.resetAt - current) / 1000));
      res.setHeader('Retry-After', String(retryAfter));
      return res.status(429).json({ error: 'Too many authentication attempts' });
    }

    const parsed = parseBasicHeader(req.get('Authorization'));
    const userMatch =
      parsed !== null
        ? crypto.timingSafeEqual(expectedUserHash, sha256(parsed.user))
        : false;
    const passMatch =
      parsed !== null
        ? crypto.timingSafeEqual(expectedPassHash, sha256(parsed.pass))
        : false;
    const valid = Boolean(userMatch & passMatch);

    if (valid) {
      return next();
    }

    if (!entry) {
      failuresByIp.set(ip, { count: 1, resetAt: current + windowMs });
    } else {
      entry.count += 1;
    }

    res.setHeader('WWW-Authenticate', 'Basic realm="CertQueue"');
    return res.status(401).json({ error: 'Authentication required' });
  };
}
