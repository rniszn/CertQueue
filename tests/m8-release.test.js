import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, it, expect, vi } from 'vitest';
import { loadConfig } from '../src/config/env.js';
import {
  ensureWritableStorageDir,
  registerProcessHandlers,
} from '../src/utils/processHandlers.js';
import { computeMedian, summarizeBenchRuns } from '../src/scripts/bench.js';

describe('M8 Release Hardening Unit Tests', () => {
  it('parses and validates TRUST_PROXY values', () => {
    const base = {
      DATABASE_URL: 'postgres://u:p@127.0.0.1:5433/db',
      REDIS_URL: 'redis://127.0.0.1:6379',
    };

    expect(loadConfig({ ...base }).trustProxy).toBe(false);
    expect(loadConfig({ ...base, TRUST_PROXY: 'true' }).trustProxy).toBe(true);
    expect(loadConfig({ ...base, TRUST_PROXY: 'false' }).trustProxy).toBe(false);
    expect(loadConfig({ ...base, TRUST_PROXY: '1' }).trustProxy).toBe(1);
    expect(loadConfig({ ...base, TRUST_PROXY: '0' }).trustProxy).toBe(0);

    expect(() => loadConfig({ ...base, TRUST_PROXY: 'invalid' })).toThrow(
      /TRUST_PROXY/
    );
    expect(() => loadConfig({ ...base, TRUST_PROXY: '-1' })).toThrow(
      /TRUST_PROXY/
    );
  });

  it('registerProcessHandlers logs a safe message and calls exit(1) on unhandledRejection', () => {
    const listeners = {};
    const onSpy = vi
      .spyOn(process, 'on')
      .mockImplementation((event, handler) => {
        listeners[event] = handler;
        return process;
      });
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const exitSpy = vi.fn();

    try {
      registerProcessHandlers({ exit: exitSpy });
      expect(typeof listeners.unhandledRejection).toBe('function');
      expect(typeof listeners.uncaughtException).toBe('function');

      const secretErr = new Error('postgres://user:supersecret@db/app');
      secretErr.code = 'ECONNRESET';
      listeners.unhandledRejection(secretErr);

      expect(exitSpy).toHaveBeenCalledWith(1);
      const logged = errSpy.mock.calls.flat().map(String).join('\n');
      expect(logged).toContain('Unhandled rejection (Error, code=ECONNRESET)');
      expect(logged).not.toContain('supersecret');
    } finally {
      onSpy.mockRestore();
      errSpy.mockRestore();
    }
  });

  it('ensureWritableStorageDir succeeds on writable directory and fails clearly on uncreatable path', async () => {
    const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'certqueue-storage-'));
    try {
      const resolved = ensureWritableStorageDir(tempDir);
      expect(resolved).toBe(path.resolve(tempDir));
      const entries = await fs.readdir(tempDir);
      expect(entries).toEqual([]);

      const blockingFile = path.join(tempDir, 'not-a-dir');
      await fs.writeFile(blockingFile, 'x');
      const uncreatable = path.join(blockingFile, 'pdfs');

      expect(() => ensureWritableStorageDir(uncreatable)).toThrow(
        /STORAGE_DIR is not writable/
      );
      expect(() => ensureWritableStorageDir('')).toThrow(
        /STORAGE_DIR must be a non-empty/
      );
    } finally {
      await fs.rm(tempDir, { recursive: true, force: true });
    }
  });

  it('computeMedian and summarizeBenchRuns calculate medians accurately', () => {
    expect(computeMedian([30, 10, 20])).toBe(20);
    expect(computeMedian([10, 40, 20, 30])).toBe(25);
    expect(() => computeMedian([])).toThrow();

    const summary = summarizeBenchRuns([
      { totalTimeSec: 12, pdfsPerSec: 160, emailsPerSec: 150, peakQueueDepth: 1900, failures: 0 },
      { totalTimeSec: 10, pdfsPerSec: 200, emailsPerSec: 195, peakQueueDepth: 1800, failures: 0 },
      { totalTimeSec: 15, pdfsPerSec: 130, emailsPerSec: 125, peakQueueDepth: 2000, failures: 1 },
    ]);

    expect(summary).toEqual({
      totalTimeSec: 12,
      pdfsPerSec: 160,
      emailsPerSec: 150,
      peakQueueDepth: 1900,
      failures: 0,
    });
  });
});
