# CertQueue Benchmark Results

**Date:** 2026-12-11
**Workload:** 200-participant warm-up followed by 3 measured runs of 2,000 participants each (median reported), using real PDFKit generation and `EMAIL_DRIVER=mock`.
**Environment:**
- **Host CPU:** 13th Gen Intel(R) Core(TM) i5-13420H (12 cores)
- **Host RAM:** 15.7 GB
- **Docker VM:** 12 CPUs, 7.6 GB RAM
- **Node.js:** v24.0.0
- **Email worker:** 1 container, `EMAIL_DRIVER=mock`, `EMAIL_WORKER_CONCURRENCY=4`, `EMAIL_RATE_MAX=1000`, `EMAIL_RATE_DURATION_MS=1000`
- **Background state:** Automated test/build run only; no other heavy user applications running.

## Exact Commands

```powershell
# Shared settings for all configurations
$env:POSTGRES_PASSWORD = "<throwaway>"
$env:BASIC_AUTH_USER = "admin"
$env:BASIC_AUTH_PASS = "<throwaway>"
$env:EMAIL_DRIVER = "mock"
$env:EMAIL_RATE_MAX = "1000"
$env:EMAIL_RATE_DURATION_MS = "1000"
$env:EMAIL_WORKER_CONCURRENCY = "4"

# Config A (1 container x concurrency 1)
$env:PDF_WORKER_CONCURRENCY = "1"
docker compose -f docker-compose.prod.yml down -v
docker compose -f docker-compose.prod.yml up --build -d --scale pdf-worker=1
npm run bench '--' --count 2000 --label "A-1x1"

# Config B (1 container x concurrency 2)
$env:PDF_WORKER_CONCURRENCY = "2"
docker compose -f docker-compose.prod.yml down -v
docker compose -f docker-compose.prod.yml up -d --scale pdf-worker=1
npm run bench '--' --count 2000 --label "B-1x2"

# Config C (1 container x concurrency 4)
$env:PDF_WORKER_CONCURRENCY = "4"
docker compose -f docker-compose.prod.yml down -v
docker compose -f docker-compose.prod.yml up -d --scale pdf-worker=1
npm run bench '--' --count 2000 --label "C-1x4"

# Config D (1 container x concurrency 8)
$env:PDF_WORKER_CONCURRENCY = "8"
docker compose -f docker-compose.prod.yml down -v
docker compose -f docker-compose.prod.yml up -d --scale pdf-worker=1
npm run bench '--' --count 2000 --label "D-1x8"

# Config E (2 containers x concurrency 4)
$env:PDF_WORKER_CONCURRENCY = "4"
docker compose -f docker-compose.prod.yml down -v
docker compose -f docker-compose.prod.yml up -d --scale pdf-worker=2
npm run bench '--' --count 2000 --label "E-2x4"

# Config F (4 containers x concurrency 4)
$env:PDF_WORKER_CONCURRENCY = "4"
docker compose -f docker-compose.prod.yml down -v
docker compose -f docker-compose.prod.yml up -d --scale pdf-worker=4
npm run bench '--' --count 2000 --label "F-4x4"
```

*Note: During the actual run of A–C, `npm run bench -- --count 2000 --label ...` was invoked without quoting `'--'` in PowerShell, so `bench.js` printed `Label: default` for A–C while still using the default `count = 2000`; counts and measured results are unaffected.*

## Results (Median of 3 Runs, N = 2,000)

| Config | PDF Containers x Concurrency | ingest_s | pdf_stage_s | pdfs_per_sec | total_s | certs_per_sec | peak_backlog[^1] | failures |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 1 x 1 | 1.17 | 21.30 | 93.9 | 21.30 | 93.9 | 1967 | 0 |
| B | 1 x 2 | 1.41 | 13.66 | 146.4 | 13.66 | 146.4 | 1929 | 0 |
| C | 1 x 4 | 1.12 | 9.91 | 201.7 | 9.91 | 201.7 | 1921 | 0 |
| D | 1 x 8 | 1.58 | 9.60 | 208.4 | 9.60 | 208.4 | 1916 | 0 |
| E | 2 x 4 | 1.34 | 6.40 | 312.4 | 7.76 | 257.6 | 1899 | 0 |
| F | 4 x 4 | 1.48 | 4.75 | 420.7 | 7.79 | 256.8 | 1923 | 0 |

[^1]: `peak_backlog` is approximately `N` (`~2000`) in every run because all `N` jobs are enqueued in one batch at the start of the run, so it reflects batch size rather than queue saturation.

## Method and caveats

- The HTTP load generator, PostgreSQL, Redis, API server, and all worker containers shared one 12-core laptop, so CPU contention between services is part of the measured timings.
- Email delivery used `EMAIL_DRIVER=mock` (`EMAIL_RATE_MAX=1000/1000ms`), so the email and end-to-end numbers do **not** represent real SMTP throughput (real providers throttle much lower, e.g., Mailtrap's free sandbox allows roughly 1 email per 10 s).
- Every row used a single built-in-font certificate template and short Latin-1 names (`Bench User 1`..`2000`).
- Only 3 measured runs were executed per configuration after the warm-up, so variance is not characterised beyond the median.

## Analysis

Inside a single `pdf-worker` container, raising concurrency from `1` to `4` more than doubles PDF generation throughput (`93.9` to `201.7 PDFs/s`), while raising concurrency from `4` to `8` yields almost no improvement (`208.4 PDFs/s`). This plateau within one container is likely because PDFKit renders synchronously on a single Node.js event-loop thread per process (hypothesis; per-container CPU usage was not profiled). Scaling horizontally across multiple `pdf-worker` containers (`1x4 -> 2x4 -> 4x4`) continues to scale the PDF stage up to `420.7 PDFs/s` (`pdf_stage_s` drops from `9.91s` to `4.75s`). End-to-end throughput (`certs_per_sec`) stops improving between `2x4` (`257.6 certs/s`, `7.76s`) and `4x4` (`256.8 certs/s`, `7.79s`) because the single `email-worker` container (`concurrency=4`) becomes the downstream bottleneck once PDF generation finishes faster than ~`7.8s`.
