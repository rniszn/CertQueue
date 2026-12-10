import path from 'node:path';

/**
 * Resolves a relative pdf_path against storageDir and guarantees it cannot escape storageDir.
 * Returns the resolved absolute path, or null if invalid or unsafe.
 */
export function resolveSafePdfPath(storageDir, pdfPath) {
  if (typeof pdfPath !== 'string') {
    return null;
  }
  const trimmed = pdfPath.trim();
  if (!trimmed) {
    return null;
  }
  if (
    path.isAbsolute(trimmed) ||
    path.win32.isAbsolute(trimmed) ||
    trimmed.startsWith('/') ||
    trimmed.startsWith('\\')
  ) {
    return null;
  }

  const normalized = trimmed.replace(/\\/g, '/');
  const segments = normalized.split('/');
  if (segments.some((seg) => seg === '..')) {
    return null;
  }

  const absRoot = path.resolve(storageDir);
  const absPdfPath = path.resolve(absRoot, normalized);
  if (!absPdfPath.startsWith(absRoot + path.sep)) {
    return null;
  }

  return absPdfPath;
}
