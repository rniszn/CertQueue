import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Queue } from 'bullmq';
import { loadConfig } from '../config/env.js';
import { EMAIL_QUEUE, PDF_QUEUE } from '../queue/constants.js';
import { getBullMQConnectionOptions } from '../queue/redis.js';

/**
 * Computes the median of a non-empty numeric array.
 */
export function computeMedian(values) {
  if (!Array.isArray(values) || values.length === 0) {
    throw new Error('computeMedian requires a non-empty array');
  }
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if (sorted.length % 2 === 1) {
    return sorted[mid];
  }
  return (sorted[mid - 1] + sorted[mid]) / 2;
}

/**
 * Computes the median summary across multiple benchmark runs.
 */
export function summarizeBenchRuns(runs) {
  if (!Array.isArray(runs) || runs.length === 0) {
    throw new Error('summarizeBenchRuns requires at least one run');
  }
  return {
    totalTimeSec: computeMedian(runs.map((r) => r.totalTimeSec)),
    pdfsPerSec: computeMedian(runs.map((r) => r.pdfsPerSec)),
    emailsPerSec: computeMedian(runs.map((r) => r.emailsPerSec)),
    peakQueueDepth: computeMedian(runs.map((r) => r.peakQueueDepth)),
    failures: computeMedian(runs.map((r) => r.failures)),
  };
}

function buildBenchCsv(count, tag) {
  const lines = ['name,email'];
  for (let i = 1; i <= count; i++) {
    lines.push(`Bench User ${i},bench.${tag}.${i}@example.test`);
  }
  return lines.join('\n') + '\n';
}

function parseCountArg(argv) {
  const idx = argv.indexOf('--count');
  if (idx !== -1 && argv[idx + 1]) {
    const parsed = Number(argv[idx + 1]);
    if (Number.isSafeInteger(parsed) && parsed > 0) {
      return parsed;
    }
  }
  return 2000;
}

async function runSingleBench({ baseUrl, authHeader, count, label, pdfQueue, emailQueue }) {
  const createRes = await fetch(`${baseUrl}/events`, {
    method: 'POST',
    headers: {
      Authorization: authHeader,
      'X-CertQueue-Client': '1',
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      name: `Bench ${label} (${count})`,
      event_date: '2026-12-10',
    }),
  });
  if (!createRes.ok) {
    throw new Error(`POST /events failed: ${createRes.status}`);
  }
  const event = await createRes.json();

  const csvContent = buildBenchCsv(count, `${label}_${Date.now()}`);
  const formData = new FormData();
  formData.append(
    'file',
    new Blob([csvContent], { type: 'text/csv' }),
    `bench-${label}.csv`
  );

  const startedAt = Date.now();
  const uploadRes = await fetch(`${baseUrl}/events/${event.id}/upload`, {
    method: 'POST',
    headers: {
      Authorization: authHeader,
      'X-CertQueue-Client': '1',
    },
    body: formData,
  });
  if (!uploadRes.ok) {
    throw new Error(`POST /events/${event.id}/upload failed: ${uploadRes.status}`);
  }

  let peakQueueDepth = 0;
  let finalCounts = null;

  while (true) {
    const [progRes, pdfCounts, emailCounts] = await Promise.all([
      fetch(`${baseUrl}/events/${event.id}/progress`, {
        headers: { Authorization: authHeader },
      }),
      pdfQueue.getJobCounts(),
      emailQueue.getJobCounts(),
    ]);

    if (!progRes.ok) {
      throw new Error(`GET /events/${event.id}/progress failed: ${progRes.status}`);
    }
    const prog = await progRes.json();
    const c = prog.counts;

    const depth =
      (pdfCounts.waiting || 0) +
      (pdfCounts.active || 0) +
      (emailCounts.waiting || 0) +
      (emailCounts.active || 0) +
      (emailCounts['waiting-children'] || 0);
    if (depth > peakQueueDepth) {
      peakQueueDepth = depth;
    }

    const active =
      (c.pending || 0) +
      (c.queued || 0) +
      (c.generating || 0) +
      (c.generated || 0) +
      (c.sending || 0);
    if (active === 0) {
      finalCounts = c;
      break;
    }

    await new Promise((r) => setTimeout(r, 250));
  }

  const totalTimeSec = (Date.now() - startedAt) / 1000;
  const sent = finalCounts.sent || 0;
  const failures = finalCounts.failed || 0;

  return {
    totalTimeSec,
    pdfsPerSec: (sent + failures) / totalTimeSec,
    emailsPerSec: sent / totalTimeSec,
    peakQueueDepth,
    failures,
  };
}

async function main() {
  const config = loadConfig();
  if (!config.basicAuthUser || !config.basicAuthPass) {
    throw new Error('BASIC_AUTH_USER and BASIC_AUTH_PASS must be set');
  }

  const count = parseCountArg(process.argv);
  const baseUrl = (process.env.BENCH_BASE_URL || `http://127.0.0.1:${config.port}`).replace(/\/$/, '');
  const authHeader = `Basic ${Buffer.from(`${config.basicAuthUser}:${config.basicAuthPass}`).toString('base64')}`;

  const connection = getBullMQConnectionOptions(config.redisUrl);
  const pdfQueue = new Queue(PDF_QUEUE, { connection, prefix: config.queuePrefix });
  const emailQueue = new Queue(EMAIL_QUEUE, { connection, prefix: config.queuePrefix });

  try {
    console.log('Running warm-up (200 participants)...');
    await runSingleBench({
      baseUrl,
      authHeader,
      count: 200,
      label: 'warmup',
      pdfQueue,
      emailQueue,
    });

    const runs = [];
    for (let i = 1; i <= 3; i++) {
      console.log(`Running measured pass ${i}/3 (${count} participants)...`);
      const result = await runSingleBench({
        baseUrl,
        authHeader,
        count,
        label: `run${i}`,
        pdfQueue,
        emailQueue,
      });
      runs.push(result);
      console.log(
        `  Pass ${i}: ${result.totalTimeSec.toFixed(2)}s, ${result.pdfsPerSec.toFixed(1)} PDFs/s, ${result.emailsPerSec.toFixed(1)} emails/s, peak=${result.peakQueueDepth}, failures=${result.failures}`
      );
    }

    const median = summarizeBenchRuns(runs);
    const cpus = os.cpus();
    const totalRamGb = (os.totalmem() / 1024 ** 3).toFixed(1);

    console.log('\n=== Benchmark Summary (Median of 3 runs) ===');
    console.log(`Participants per run : ${count}`);
    console.log(`Total time (s)       : ${median.totalTimeSec.toFixed(2)}`);
    console.log(`PDFs / sec           : ${median.pdfsPerSec.toFixed(1)}`);
    console.log(`Emails / sec         : ${median.emailsPerSec.toFixed(1)}`);
    console.log(`Peak queue depth     : ${median.peakQueueDepth}`);
    console.log(`Failures             : ${median.failures}`);
    console.log('--- Environment ---');
    console.log(`CPU                  : ${cpus[0]?.model || 'unknown'} (${cpus.length} cores)`);
    console.log(`Total RAM            : ${totalRamGb} GB`);
    console.log(`Node.js              : ${process.version}`);
    console.log(`PDF_WORKER_CONCURRENCY: ${config.pdfWorkerConcurrency}`);
    console.log(
      `Email settings       : driver=${config.emailDriver}, concurrency=${config.emailWorkerConcurrency}, rate=${config.emailRateMax}/${config.emailRateDurationMs}ms`
    );
  } finally {
    await Promise.allSettled([pdfQueue.close(), emailQueue.close()]);
  }
}

const isCli =
  process.argv[1] &&
  path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));

if (isCli) {
  main().catch((err) => {
    console.error('Benchmark failed:', err.message);
    process.exit(1);
  });
}
