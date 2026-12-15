# CertQueue

A bulk PDF certificate generator and email delivery system built with Node.js, Express, BullMQ, Redis, and PostgreSQL.

[![CI](https://github.com/rniszn/CertQueue/actions/workflows/ci.yml/badge.svg)](https://github.com/rniszn/CertQueue/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## What It Does

CertQueue lets event organisers create an event, upload a CSV of participants (`name, email`), and generate and email a personalised A4 PDF certificate to each participant in the background. Uploads are validated row by row and persisted in PostgreSQL before work is queued in Redis via BullMQ Flows. Separate PDF and email worker processes render certificates atomically, handle SMTP throttling and retries, and surface live progress, failure inspection, and one-click retries through a web dashboard.

| Events & Upload | Live Progress | Failures & Retry | Queue Monitor |
| :---: | :---: | :---: | :---: |
| ![Events list](docs/screenshots/01-events-list.png) | ![Progress](docs/screenshots/02-progress.png) | ![Failures and retry](docs/screenshots/03-failures-retry.png) | ![Queue monitor](docs/screenshots/04-queue-monitor.png) |

| Email with PDF | Generated Certificate | Mobile View |
| :---: | :---: | :---: |
| ![Email with PDF](docs/screenshots/05-email-with-pdf.png) | ![Certificate](docs/screenshots/06-certificate.png) | ![Mobile](docs/screenshots/07-mobile.png) |

## Architecture

```mermaid
flowchart LR
  Browser["Browser / Dashboard"] -->|HTTP Basic Auth + CSRF header| API["Express API"]
  API -->|Claim & status updates| PG[("PostgreSQL")]
  API -->|Add Flow: email parent + PDF child| Redis[("Redis / BullMQ")]
  Redis --> PDFW["pdf-worker"]
  PDFW -->|Write temp then rename| Storage[("Shared PDF Volume")]
  PDFW -->|Update status| PG
  Redis --> EmailW["email-worker"]
  EmailW -->|Read PDF| Storage
  EmailW -->|Update status| PG
  EmailW -->|SMTP / Mock| Mail["SMTP Server"]
  Recovery["recovery sweeper"] -->|Advisory lock + reconcile| PG
  Recovery -->|Re-add missing/stalled jobs| Redis
```

PostgreSQL is the source of truth for certificate state, uniqueness (`UNIQUE(event_id, email)`), and error history; Redis holds only `{ certificateId }` job pointers and queue state. Because job IDs are deterministic (`cert-<id>-pdf`, `cert-<id>-email`) and workers read fresh state from PostgreSQL, Redis is disposable: if Redis is flushed or restarted empty, the recovery sweeper rebuilds the queues from non-terminal PostgreSQL rows.

## Certificate State Machine

```mermaid
stateDiagram-v2
  [*] --> pending: CSV upload
  pending --> queued: claim-first enqueue
  queued --> generating: pdf-worker claims
  generating --> generated: PDF saved
  generated --> sending: email-worker claims
  sending --> sent: email accepted
  generating --> failed: unrecoverable or max attempts
  sending --> failed: 5xx reject or max attempts
  failed --> pending: POST /events/:id/retry-failed
  sent --> [*]
```

## Quick Start

### Production Stack (Docker Compose)

1. Set throwaway or real credentials in your shell (`POSTGRES_PASSWORD` must use only URL-safe characters: letters, digits, `- _ . ~` because it is embedded in `DATABASE_URL`):

```powershell
$env:POSTGRES_PASSWORD = "replace-with-url-safe-password"
$env:BASIC_AUTH_PASS = "replace-with-strong-password"
docker compose -f docker-compose.prod.yml up --build -d
```

2. Open `http://127.0.0.1:3000/` and sign in with `BASIC_AUTH_USER` (default `admin`) and `BASIC_AUTH_PASS`.
3. Create an event, drag and drop a `.csv` file, and watch live progress. Click **Queue Monitor** (or visit `/admin/queues`) for the read-only BullMQ dashboard.
4. Stop cleanly (`SIGTERM` graceful shutdown): `npm run docker:prod:down` (or `docker compose -f docker-compose.prod.yml down`).

### Local Development Setup

```bash
cp .env.example .env
npm install
npm run docker:up       # starts dev Postgres (127.0.0.1:5433) and Redis (127.0.0.1:6379)
npm run migrate         # applies SQL migrations to development DB
npm start               # API server (or: npm run dev)
npm run worker:pdf      # PDF generation worker
npm run worker:email    # email delivery worker (defaults to EMAIL_DRIVER=mock)
npm run recovery        # recovery sweeper (or: npm run recovery -- --once)
npm run demo:seed       # seeds a 40-participant demo event (refuses NODE_ENV=production)
npm test                # runs all 88 tests against DATABASE_URL_TEST
```

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `NODE_ENV` | `development` | Runtime mode; `production` refuses empty or `changeme` `BASIC_AUTH_PASS` |
| `PORT` | `3000` | HTTP port for the Express API |
| `DATABASE_URL` | — | PostgreSQL connection string (required) |
| `DATABASE_URL_TEST` | `""` | Separate PostgreSQL database used exclusively by Vitest |
| `REDIS_URL` | — | Redis connection string (required) |
| `QUEUE_PREFIX` | `certqueue` | BullMQ key prefix (tests use random prefixes) |
| `STORAGE_DIR` | `./storage/pdfs` | Directory for generated PDFs (`/app/storage/pdfs` in prod compose) |
| `BASIC_AUTH_USER` | `admin` | HTTP Basic Auth username |
| `BASIC_AUTH_PASS` | — | HTTP Basic Auth password (required in prod compose and `server.js`) |
| `TRUST_PROXY` | `false` | Express `trust proxy` setting (`true`, `false`, or hop count) |
| `PDF_WORKER_CONCURRENCY` | `4` | Concurrent PDF jobs per `pdf-worker` process |
| `EMAIL_DRIVER` | `mock` | `mock` (in-memory) or `smtp` (Nodemailer) |
| `EMAIL_WORKER_CONCURRENCY` | `2` | Concurrent email jobs per `email-worker` process |
| `EMAIL_RATE_MAX` | `1` | Max email jobs per `EMAIL_RATE_DURATION_MS` window |
| `EMAIL_RATE_DURATION_MS` | `1000` | BullMQ rate-limiter window in ms |
| `EMAIL_RATE_LIMIT_BACKOFF_MS` | `10000` | Worker pause duration on `rate_limited` SMTP responses |
| `EMAIL_MAX_RATE_LIMIT_DEFERRALS` | `20` | Max rate-limit deferrals per job before falling back to transient failure |
| `SMTP_HOST` / `SMTP_PORT` | `""` / `2525` | SMTP server host and port (required when `EMAIL_DRIVER=smtp`) |
| `SMTP_USER` / `SMTP_PASS` | `""` | SMTP credentials (required when `EMAIL_DRIVER=smtp`) |
| `EMAIL_FROM` | `""` | Sender address (required when `EMAIL_DRIVER=smtp`) |
| `RECOVERY_INTERVAL_MS` | `60000` | Interval between recovery sweeper ticks |
| `RECOVERY_STALE_AFTER_MS` | `120000` | Age before non-terminal DB rows are checked against Redis |
| `RECOVERY_RUN_BUDGET_MS` | `30000` | Max duration per recovery pass before yielding cursor |
| `POSTGRES_USER` / `POSTGRES_DB` | `certqueue` | Prod compose database user and database name |
| `POSTGRES_PASSWORD` | — | Prod compose database password (required, URL-safe characters only) |

## API

| Method | Path | Auth | Purpose |
| --- | --- | --- | --- |
| `GET` | `/health` | Public | Checks PostgreSQL and Redis connectivity (`200` or `503`) |
| `GET` | `/events` | Basic Auth | Lists events newest first with grouped status counts |
| `POST` | `/events` | Basic Auth + CSRF | Creates an event (`name`, `event_date` `YYYY-MM-DD`) |
| `POST` | `/events/:id/upload` | Basic Auth + CSRF | Parses CSV (max 2 MB / 5,000 rows), inserts valid rows, enqueues Flows |
| `GET` | `/events/:id/progress` | Basic Auth | Returns total and per-status counts for an event |
| `GET` | `/events/:id/failures` | Basic Auth | Paginated failed certificates (`limit` 1–200, `offset` >= 0) |
| `POST` | `/events/:id/retry-failed` | Basic Auth + CSRF | Resets eligible `failed` rows to `pending` and re-enqueues |
| `GET` | `/certificates/:id/pdf` | Basic Auth | Streams validated PDF with traversal guard (`Content-Disposition: attachment`) |
| `GET` | `/admin/stats` | Basic Auth | Returns live `pdf` and `email` BullMQ job counts (`503` if unavailable) |
| `GET` | `/admin/queues` | Basic Auth | Read-only `@bull-board` queue monitor UI |
| `GET` | `/` | Basic Auth | Static web dashboard (`public/`) |

## Design Decisions and Trade-Offs

- **Claim-first enqueue with `FOR UPDATE SKIP LOCKED`:** `enqueuePending()` claims up to 500 `pending` rows as `queued` in PostgreSQL *before* calling `flowProducer.addBulk()`. A fast worker can never pick up a job whose row is still `pending`, and concurrent `enqueuePending()` calls cannot double-claim rows. If `addBulk()` fails, the claimed chunk reverts to `pending`.
- **BullMQ Flows with `failParentOnFailure`:** Each certificate is a Flow where the email job is the parent and the PDF job is the child with `failParentOnFailure: true`. A permanently failed PDF job fails its parent immediately so no email job runs without a certificate; workers read `pdf_path` from PostgreSQL rather than child return values.
- **At-least-once delivery with deterministic `Message-ID`:** If the email worker crashes after `smtp.sendMail()` succeeds but before PostgreSQL records `sent`, recovery or BullMQ stall detection resends the email. Every message carries `<cert-<id>@certqueue.local>` so duplicates are traceable.
- **Capped rate-limit deferrals without burning attempts:** `classifyEmailError()` separates `rate_limited` responses (e.g., Mailtrap `"550 5.7.0 Too many emails per second"`) from `transient` and `permanent` errors. On `rate_limited`, the worker pauses the queue via `worker.rateLimit(backoffMs)` and throws `Worker.RateLimitError()` so retry attempts are not consumed, up to `EMAIL_MAX_RATE_LIMIT_DEFERRALS` (default `20`), preventing poison-pill infinite loops.
- **Recovery sweeper with advisory lock:** `src/workers/recovery.js` acquires PostgreSQL `pg_try_advisory_lock` so only one sweeper acts at a time, scans stale non-terminal rows with keyset pagination (`id > $last`) and a per-run cursor/budget, skips `active` jobs, removes non-active broken jobs, and re-adds missing Flows or email jobs.
- **Error classification & PII-safe logging:** Raw library/SMTP errors are never stored in PostgreSQL or printed with participant names/emails; workers map failures to fixed messages (`PDF generation failed`, `Email delivery failed`, `Email delivery rejected`, `Certificate PDF missing`, `Name contains characters the certificate font cannot render`) and log only IDs and error codes.
- **Security model:** `createApp()` fails closed unless `auth` is provided. HTTP Basic Auth hashes both sides with SHA-256 and compares both user and password with `crypto.timingSafeEqual` (no short-circuit), throttled at 10 failures/min per IP (`429` + `Retry-After`) with lazy eviction above 1,000 tracked IPs. All mutating requests require `X-CertQueue-Client: 1` (`403` otherwise) with no CORS headers, `/certificates/:id/pdf` and `emailProcessor` share `resolveSafePdfPath()` + `%PDF`/`%%EOF` validation, CSP is strict `'self'` on the UI (relaxed only on `/admin/queues`), and `public/app.js` uses `textContent` exclusively (`innerHTML` is forbidden by test).

## Benchmarks

Median of 3 runs of 2,000 participants (after a 200-row warm-up) using real PDFKit generation and `EMAIL_DRIVER=mock`:

| Config | PDF Containers x Concurrency | ingest_s | pdf_stage_s | pdfs_per_sec | total_s | certs_per_sec | failures |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 1 x 1 | 1.17 | 21.30 | 93.9 | 21.30 | 93.9 | 0 |
| B | 1 x 2 | 1.41 | 13.66 | 146.4 | 13.66 | 146.4 | 0 |
| C | 1 x 4 | 1.12 | 9.91 | 201.7 | 9.91 | 201.7 | 0 |
| D | 1 x 8 | 1.58 | 9.60 | 208.4 | 9.60 | 208.4 | 0 |
| E | 2 x 4 | 1.34 | 6.40 | 312.4 | 7.76 | 257.6 | 0 |
| F | 4 x 4 | 1.48 | 4.75 | 420.7 | 7.79 | 256.8 | 0 |

Raising concurrency in a single `pdf-worker` container scales PDF throughput from `93.9` (`1x1`) to `201.7 PDFs/s` (`1x4`) before plateauing at `208.4 PDFs/s` (`1x8`), while adding `pdf-worker` containers scales the PDF stage up to `420.7 PDFs/s` (`4x4`). End-to-end throughput plateaus around `257 certs/s` (`2x4` vs `4x4`) once the single `email-worker` (`concurrency=4`) becomes the downstream bottleneck.

All services shared one 12-core laptop using `EMAIL_DRIVER=mock` (`1000/1000ms`), a single Latin-1 template, and 3 measured runs per config, so email numbers do not reflect real SMTP provider limits. See [docs/benchmark-results.md](docs/benchmark-results.md) for full environment details, commands, and caveats.

To run the benchmark yourself against a running stack (with `BASIC_AUTH_USER` and `BASIC_AUTH_PASS` set in your shell): `npm run bench -- --count 2000 --label "1x4"` (in PowerShell, quote `'--'`).

## Testing

The suite has **88 tests across 9 files**, run sequentially (`vitest.config.js` sets `fileParallelism: false` so recovery scans on `DATABASE_URL_TEST` do not cross-talk):

- `tests/m1-foundation.test.js`: migrations, DB constraints, Redis `noeviction` check, BullMQ round-trip, `/health`
- `tests/m2-csv-validator.test.js`: pure CSV parsing, BOM/CRLF/quoted multiline row numbers, validation rules
- `tests/m2-upload.test.js`: `POST /events`, `POST /events/:id/upload`, `413`/`400`/`404` status codes, JSON error handling
- `tests/m3-producer.test.js`: claim-first `enqueuePending`, chunk rollback, concurrent calls, fail-fast Redis timeout, `/progress`
- `tests/m4-pdf-worker.test.js`: PDFKit output validation, atomic temp-write/rename, reuse, Latin-1 check, real BullMQ retries
- `tests/m5-email-worker.test.js`: error classification, SMTP stub, rate-limit `Worker.RateLimitError` deferral cap, end-to-end flow
- `tests/m6-reliability.test.js`: recovery sweeper, advisory lock, cursor pagination, Redis flush rebuild, `POST /events/:id/retry-failed`
- `tests/m7-dashboard.test.js`: Basic Auth, IP throttle, CSRF header, `pathGuard`, `/events`, `/failures`, `/certificates/:id/pdf`, read-only `bull-board`, XSS check
- `tests/m8-release.test.js`: `TRUST_PROXY` validation, `processHandlers`, writable `STORAGE_DIR` check, `bench.js` median helper, `/admin/stats`

GitHub Actions (`.github/workflows/ci.yml`) runs `npm ci` and `npm test` on every push and PR to `main` against PostgreSQL 16 and Redis 7 service containers, plus a non-blocking `npm audit --omit=dev --audit-level=high` job.

## Known Limitations

- **Latin-1 certificate font:** PDFKit built-in fonts only render printable ASCII and Latin-1 characters; non-Latin names fail permanently by design.
- **Mailtrap sandbox limits:** Free Mailtrap sandboxes throttle to roughly 1 email per 10 seconds and cap total messages at 50.
- **Single-host storage:** PDFs are shared between `api`, `pdf-worker`, and `email-worker` via a local directory or Docker named volume, which assumes a single host.
- **In-memory auth throttle:** Failed-login rate limiting is stored per API process and resets on restart.
- **Shared-credential retry endpoint:** `POST /events/:id/retry-failed` is protected only by HTTP Basic Auth and the `X-CertQueue-Client` header.
- **Unstyled HTML email:** The email body is plain text plus minimal unstyled HTML.

## What I Would Do Next

- Move generated PDFs to S3-compatible object storage so workers and API instances can scale across multiple hosts.
- Replace single-credential Basic Auth with per-user accounts, sessions, and role-based access control.
- Bundle a Unicode `.ttf` font for PDFKit to support Devanagari, CJK, and other non-Latin scripts.
- Add styled HTML email templates per event.
- Export Prometheus metrics (queue depth, stage durations, SMTP error rates).
- Back the auth throttle with Redis so multiple API instances share rate-limit state.

## License

[MIT](LICENSE)
