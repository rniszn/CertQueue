import fs from 'node:fs';
import path from 'node:path';

/**
 * Registers process-level unhandledRejection and uncaughtException handlers
 * that log a safe message (no secrets) and exit non-zero so Docker restarts the container.
 */
export function registerProcessHandlers({ exit = (code) => process.exit(code) } = {}) {
  process.on('unhandledRejection', (reason) => {
    const code = reason?.code ?? 'none';
    const name = reason?.name ?? 'Error';
    console.error(`Unhandled rejection (${name}, code=${code})`);
    exit(1);
  });

  process.on('uncaughtException', (err) => {
    const code = err?.code ?? 'none';
    const name = err?.name ?? 'Error';
    console.error(`Uncaught exception (${name}, code=${code})`);
    exit(1);
  });
}

/**
 * Verifies at startup that STORAGE_DIR exists (or can be created) and is writable.
 * Fails fast with a clear message if permissions or path are invalid.
 */
export function ensureWritableStorageDir(storageDir) {
  if (!storageDir || typeof storageDir !== 'string' || !storageDir.trim()) {
    throw new Error('STORAGE_DIR must be a non-empty directory path');
  }
  const resolved = path.resolve(storageDir);
  try {
    fs.mkdirSync(resolved, { recursive: true });
    fs.accessSync(resolved, fs.constants.W_OK);
    const probePath = path.join(
      resolved,
      `.write-probe-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    );
    fs.writeFileSync(probePath, '');
    fs.unlinkSync(probePath);
    return resolved;
  } catch (err) {
    throw new Error(
      `STORAGE_DIR is not writable (${resolved}): ${err?.code || 'EACCES'}`
    );
  }
}
