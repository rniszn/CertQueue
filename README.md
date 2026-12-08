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
