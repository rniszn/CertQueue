# CertQueue

Bulk PDF certificate generator and emailer for college events.

An organiser creates an event, uploads a participant CSV (`name`, `email`), and CertQueue validates the rows, stores records in PostgreSQL, and processes personalised PDF certificates and emails asynchronously using BullMQ Flows on Redis.

## Stack

- **Runtime:** Node.js (ES Modules)
- **API:** Express
- **Queue & Flows:** BullMQ + Redis (`noeviction`)
- **Database:** PostgreSQL (`pg`)
- **PDF Generation:** PDFKit
- **Email:** Mailtrap (development) / mock driver (load testing)
- **Monitoring:** bull-board
- **Testing:** Vitest + Supertest
- **Infrastructure:** Docker Compose

## Modules

- **M1 Foundation:** Project structure, env config, Docker Compose, DB schema & migrations, Redis/Postgres health check.
- **M2 Upload:** CSV parsing and validation.
- **M3 Producer:** Certificate records and BullMQ Flow creation.
- **M4 PDF Worker:** Certificate template and atomic PDF generation.
- **M5 Email Worker:** Rate-limited email delivery with PDF attachments.
- **M6 Reliability:** Retries, exponential backoff, dead-letter handling, recovery.
- **M7 Dashboard:** Upload UI, progress screen, and `bull-board`.
- **M8 Release:** Load testing (1 vs 4 workers), single-host Docker Compose deployment, final docs.

## Setup

### Prerequisites
- Node.js 20+ (tested on v24)
- Docker & Docker Compose

### Local Development
1. Copy the example environment file:
   - Windows (PowerShell): `Copy-Item .env.example .env`
   - macOS/Linux: `cp .env.example .env`
2. Install dependencies:
   `npm install`
3. Start PostgreSQL and Redis:
   `npm run docker:up`
4. Run database migrations:
   `npm run migrate`
5. Start the API server:
   `npm start` (or `npm run dev` for watch mode)
6. Start the PDF worker (in a separate terminal):
   `npm run worker:pdf`
7. Start the email worker (in a separate terminal; `EMAIL_DRIVER` defaults to `mock`; set it to `smtp` only after filling the SMTP variables in `.env`):
   `npm run worker:email`
8. Start the recovery sweeper (optional in dev; `-- --once` runs a single pass):
   `npm run recovery` (or `npm run recovery -- --once`)
9. Run tests (uses `DATABASE_URL_TEST` so dev data is untouched):
   `npm test`

   *(Note: `vitest.config.js` sets `fileParallelism: false` so test files run sequentially — the recovery sweeper scans all stale rows across the shared test database, so parallel files could otherwise see each other's temporary rows.)*

### Full-Stack Docker Quick Start
1. Copy `.env.prod.example` to `.env.prod` (never commit `.env.prod`) and set strong `POSTGRES_PASSWORD` and `BASIC_AUTH_PASS` values.
2. Start the full stack (`postgres`, `redis`, `migrate`, `api`, `pdf-worker`, `email-worker`, `recovery`):
   `docker compose --env-file .env.prod -f docker-compose.prod.yml up --build -d`
   - `api` is bound to `127.0.0.1:3000` only; `postgres` and `redis` are internal to the Docker network.
   - Set `TRUST_PROXY=true` (or hop count `1`) when running behind a reverse proxy.
3. Stop cleanly (`SIGTERM` graceful shutdown):
   `docker compose -f docker-compose.prod.yml down`

## Design Notes

- **Claim-first enqueuing:** `enqueuePending()` atomically updates up to 500 `pending` rows to `queued` in PostgreSQL (`FOR UPDATE SKIP LOCKED`) *before* calling `flowProducer.addBulk()`. This prevents a fast worker from seeing a row still marked `pending` and keeps concurrent `enqueuePending` calls from double-claiming the same certificates.
- **Minimal job payload (`certificateId` only):** Redis jobs store only `{ certificateId }` — never participant names or emails. Workers read fresh participant data and authoritative status from PostgreSQL.
- **At-least-once delivery:** Email delivery is at-least-once: if a worker crashes after sending an email but before updating PostgreSQL to `sent`, a retry can send a duplicate email.
- **Ambiguous `addBulk` timeouts & worker acceptance rule:** A timeout around `addBulk()` is an ambiguous outcome because Redis may still have accepted the job late. Therefore, **a worker accepts a job when the certificate is `'pending'` or `'queued'`**, and a later recovery sweeper handles rows stuck in `'queued'` with no job in Redis.
- **Why PostgreSQL is the duplicate guard:** BullMQ silently ignores a duplicate custom `jobId` while that job exists in Redis, but once `removeOnComplete` deletes the completed job, BullMQ allows that `jobId` again. PostgreSQL's `UNIQUE(event_id, email)` constraint and status checks are the real duplicate protection.
- **Built-in font limitation (Latin-1 only):** PDFKit's built-in fonts only support printable ASCII and Latin-1 characters. Names containing characters outside Latin-1 fail permanently with `Name contains characters the certificate font cannot render`. Bundling a Unicode `.ttf` font is a planned future improvement.
- **Email worker status guard (for M5):** When a PDF job finishes as a no-op for a `'failed'` row, its email parent job in BullMQ still runs. Therefore, the email worker must start only from `'generated'` (or `'sending'` on a re-run) and treat every other status as a safe no-op.
- **Email rate limiting & Mailtrap sandbox:** `EMAIL_RATE_MAX` (default `1`) and `EMAIL_RATE_DURATION_MS` (default `1000`) throttle the email worker via BullMQ's limiter. Mailtrap's free sandbox allows roughly 1 email per 10 s and 50 in total; when Mailtrap answers with `"550 5.7.0 Too many emails per second"` (or any 4xx/5xx rate/quota response), the worker automatically backs off (`EMAIL_RATE_LIMIT_BACKOFF_MS`, default `10000`) via `worker.rateLimit()` without consuming retry attempts.
- **Recovery sweeper & `retry-failed`:** `src/workers/recovery.js` (`npm run recovery`) uses a PostgreSQL advisory lock (`pg_try_advisory_lock`) and keyset pagination to reconcile stale non-terminal rows against Redis (orphaned `queued`/`pending`, stalled `generating`, `generated` without an email job, or `sending` without a live job). `POST /events/:id/retry-failed` resets eligible transient failures (`PDF generation failed`, `Email delivery failed`, `Certificate PDF missing`) while skipping permanent errors.
- **Auth, CSRF & Rate Limiting:** HTTP Basic Auth (`BASIC_AUTH_USER` / `BASIC_AUTH_PASS`) protects every route except `GET /health` (including `/events`, `/certificates`, `/admin/queues`, and the static UI in `public/`). When `NODE_ENV=production`, the server refuses to start if `BASIC_AUTH_PASS` is empty or `'changeme'`. Failed auth attempts are throttled in memory per client IP (10 failures/minute -> `429` with `Retry-After`); if deployed behind a reverse proxy, configure Express `trust proxy` so `req.ip` reflects the real client IP. All mutating (`POST`) requests require the `X-CertQueue-Client: 1` header (`403` otherwise); this is irrelevant under `/admin/queues` because `bull-board` is mounted with `readOnlyMode: true` and exposes no mutating actions.
- **Dashboard & Demo Seed:** Open `/` for the vanilla JS dashboard (drag-and-drop CSV upload, 2s live progress polling, failures table, retry-failed, previous events list) and `/admin/queues` for the read-only BullMQ monitor. Use `npm run demo:seed` in non-production environments to seed a demo event with ~40 fake participants (`@example.test`, including one non-Latin-1 name).

