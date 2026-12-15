import 'dotenv/config';
import { execSync } from 'node:child_process';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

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
    ingest_s: computeMedian(runs.map((r) => r.ingest_s)),
    pdf_stage_s: computeMedian(runs.map((r) => r.pdf_stage_s)),
    pdfs_per_sec: computeMedian(runs.map((r) => r.pdfs_per_sec)),
    total_s: computeMedian(runs.map((r) => r.total_s)),
    certs_per_sec: computeMedian(runs.map((r) => r.certs_per_sec)),
    peak_backlog: computeMedian(runs.map((r) => r.peak_backlog)),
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

function parseArg(argv, flag, fallback) {
  const idx = argv.indexOf(flag);
  if (idx !== -1 && argv[idx + 1] !== undefined) {
    return argv[idx + 1];
  }
  return fallback;
}

function getDockerInfo() {
  try {
    const raw = execSync('docker info --format "{{.NCPU}} {{.MemTotal}}"', {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
      timeout: 5000,
    }).trim();
    const [ncpu, memBytes] = raw.split(/\s+/).map(Number);
    if (Number.isFinite(ncpu) && Number.isFinite(memBytes)) {
      return {
        ncpu,
        memGb: (memBytes / 1024 ** 3).toFixed(1),
      };
    }
  } catch {
    // Docker CLI unavailable or daemon not running
  }
  return null;
}

async function runSingleBench({ baseUrl, authHeader, count, tag }) {
  const createRes = await fetch(`${baseUrl}/events`, {
    method: 'POST',
    headers: {
      Authorization: authHeader,
      'X-CertQueue-Client': '1',
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      name: `Bench ${tag} (${count})`,
      event_date: '2026-12-11',
    }),
  });
  if (!createRes.ok) {
    throw new Error(`POST /events failed: ${createRes.status}`);
  }
  const event = await createRes.json();

  const csvContent = buildBenchCsv(count, `${tag}_${Date.now()}`);
  const formData = new FormData();
  formData.append(
    'file',
    new Blob([csvContent], { type: 'text/csv' }),
    `bench-${tag}.csv`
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
  const ingest_s = (Date.now() - startedAt) / 1000;

  let pdf_stage_s = null;
  let peak_backlog = 0;
  let finalCounts = null;

  while (true) {
    const [progRes, statsRes] = await Promise.all([
      fetch(`${baseUrl}/events/${event.id}/progress`, {
        headers: { Authorization: authHeader },
      }),
      fetch(`${baseUrl}/admin/stats`, {
        headers: { Authorization: authHeader },
      }),
    ]);

    if (!progRes.ok) {
      throw new Error(`GET /events/${event.id}/progress failed: ${progRes.status}`);
    }
    if (!statsRes.ok) {
      throw new Error(`GET /admin/stats failed: ${statsRes.status}`);
    }

    const prog = await progRes.json();
    const stats = await statsRes.json();
    const c = prog.counts;
    const pdf = stats.pdf || {};
    const email = stats.email || {};

    const backlog =
      (pdf.waiting || 0) +
      (pdf.active || 0) +
      (email.waiting || 0) +
      (email.active || 0) +
      (email.delayed || 0);
    if (backlog > peak_backlog) {
      peak_backlog = backlog;
    }

    const pdfRemaining = (c.pending || 0) + (c.queued || 0) + (c.generating || 0);
    if (pdf_stage_s === null && pdfRemaining === 0) {
      pdf_stage_s = Math.max(0.001, (Date.now() - startedAt) / 1000);
    }

    const totalRemaining =
      pdfRemaining + (c.generated || 0) + (c.sending || 0);
    if (totalRemaining === 0) {
      finalCounts = c;
      break;
    }

    await new Promise((r) => setTimeout(r, 250));
  }

  const total_s = Math.max(0.001, (Date.now() - startedAt) / 1000);
  if (pdf_stage_s === null) {
    pdf_stage_s = total_s;
  }

  return {
    ingest_s,
    pdf_stage_s,
    pdfs_per_sec: count / pdf_stage_s,
    total_s,
    certs_per_sec: count / total_s,
    peak_backlog,
    failures: finalCounts.failed || 0,
  };
}

async function main() {
  const user = process.env.BASIC_AUTH_USER?.trim() || 'admin';
  const pass = process.env.BASIC_AUTH_PASS?.trim() || '';
  if (!pass) {
    throw new Error('BASIC_AUTH_PASS must be set in environment');
  }

  const rawCount = Number(parseArg(process.argv, '--count', '2000'));
  const count = Number.isSafeInteger(rawCount) && rawCount > 0 ? rawCount : 2000;
  const label = parseArg(process.argv, '--label', 'default');
  const port = Number(process.env.PORT) || 3000;
  const baseUrl = (process.env.BENCH_BASE_URL || `http://127.0.0.1:${port}`).replace(
    /\/$/,
    ''
  );
  const authHeader = `Basic ${Buffer.from(`${user}:${pass}`).toString('base64')}`;

  console.log(`Benchmark label: ${label}`);
  console.log('Running warm-up (200 participants)...');
  await runSingleBench({
    baseUrl,
    authHeader,
    count: 200,
    tag: `${label}_warmup`,
  });

  const runs = [];
  for (let i = 1; i <= 3; i++) {
    console.log(`Running measured pass ${i}/3 (${count} participants)...`);
    const result = await runSingleBench({
      baseUrl,
      authHeader,
      count,
      tag: `${label}_run${i}`,
    });
    runs.push(result);
    console.log(
      `  Pass ${i}: ingest=${result.ingest_s.toFixed(2)}s, pdf_stage=${result.pdf_stage_s.toFixed(2)}s (${result.pdfs_per_sec.toFixed(1)} PDFs/s), total=${result.total_s.toFixed(2)}s (${result.certs_per_sec.toFixed(1)} certs/s), peak_backlog=${result.peak_backlog}, failures=${result.failures}`
    );
  }

  const median = summarizeBenchRuns(runs);
  const cpus = os.cpus();
  const totalRamGb = (os.totalmem() / 1024 ** 3).toFixed(1);
  const dockerInfo = getDockerInfo();
  const pdfContainers = process.env.PDF_WORKER_CONTAINERS || '1';
  const pdfConcurrency = process.env.PDF_WORKER_CONCURRENCY || '4';
  const emailDriver = process.env.EMAIL_DRIVER || 'mock';
  const emailConcurrency = process.env.EMAIL_WORKER_CONCURRENCY || '2';
  const emailRateMax = process.env.EMAIL_RATE_MAX || '1';
  const emailRateDur = process.env.EMAIL_RATE_DURATION_MS || '1000';

  console.log('\n=== Benchmark Summary (Median of 3 runs) ===');
  console.log(`Label                : ${label}`);
  console.log(`Participants per run : ${count}`);
  console.log(`ingest_s             : ${median.ingest_s.toFixed(2)}`);
  console.log(`pdf_stage_s          : ${median.pdf_stage_s.toFixed(2)}`);
  console.log(`pdfs_per_sec         : ${median.pdfs_per_sec.toFixed(1)}`);
  console.log(`total_s              : ${median.total_s.toFixed(2)}`);
  console.log(`certs_per_sec        : ${median.certs_per_sec.toFixed(1)}`);
  console.log(`peak_backlog         : ${median.peak_backlog}`);
  console.log(`failures             : ${median.failures}`);
  console.log('--- Environment ---');
  console.log(`Host CPU             : ${cpus[0]?.model || 'unknown'} (${cpus.length} cores)`);
  console.log(`Host RAM             : ${totalRamGb} GB`);
  if (dockerInfo) {
    console.log(`Docker VM            : ${dockerInfo.ncpu} CPUs, ${dockerInfo.memGb} GB RAM`);
  }
  console.log(`Node.js              : ${process.version}`);
  console.log(`PDF workers          : ${pdfContainers} container(s) x concurrency ${pdfConcurrency}`);
  console.log(
    `Email settings       : driver=${emailDriver}, concurrency=${emailConcurrency}, rate=${emailRateMax}/${emailRateDur}ms`
  );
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
