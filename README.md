# Notification Service

TypeScript/Node.js notification service with health, readiness, metrics, provider-neutral email/SMS/push ports, simulator adapters, and a synchronous HTTP delivery slice. A separate worker handles booking and payment events. All delivery uses simulators.

## Requirements and run

Use Node 22.14.0 and npm 10.9.2. Run `npm ci`, then `npm run dev`. `PORT` defaults to 8080.

`GET /health`, `/ready` and `/metrics` expose process health, process-only readiness and a Prometheus metric. `POST /v1/notifications/send` accepts `{ "channel", "recipient", "body" }` and returns a simulator receipt. Responses include `X-Request-ID`; request logs omit payloads. SIGTERM shuts down gracefully.

## Quality gates

Start the local dependencies and create the service database as described below. Run `npm run hooks` once, then `npm run check`. The standard commands cover formatting, lint, type checking, unit/adapter contract tests, HTTP integration tests, build and scans (`npm audit` and Gitleaks). Do not bypass Git hooks.

## Container

Build with `docker build -t notification-service:local .`; run with `docker run --rm -p 8080:8080 notification-service:local`.

## Pull request checks

GitHub runs `Required quality` on pull requests and merge groups using `npm run check`. Locally, run the same checks with the dependencies above, then run `bash scripts/scan-image.sh` with Docker running. Docker pulls Trivy 0.69.3 automatically. A high or critical image vulnerability or a scan failure blocks this check. Fix the underlying issue and rerun the checks before merging.

## Kafka and RabbitMQ worker

Use the platform Kafka, RabbitMQ and PostgreSQL profiles, a dedicated `notification` database owned by the `notification` role, and the local-only defaults in `.env.example`. Export overrides in the shell. Provision Kafka topics `ps.booking.v1`, `ps.payment.v1` and `ps.notification.v1.dlq` first. The worker does not create them. Use the platform event contract with aggregate UUID keys, an event UUID and a UTC event timestamp. No customer address or raw event is copied to a queue or log.

```sh
go install github.com/amacneil/dbmate/v2@v2.39.0
make migrate migrate-status
npm ci
npm run build
npm run worker
```

Run the HTTP process separately with `npm start`. Its readiness covers HTTP only. For the container worker override the command with `node dist/worker.js` and provide reachable broker and database URLs. SIGTERM stops consumption and drains active work. On infrastructure failure the worker exits nonzero for supervisor restart. Check broker health, topic provisioning, database ownership and migrations before restarting.

The additive migration creates the notification inbox and attempt history. Apply it before starting the worker. Roll back the application by stopping the worker and keeping rows for replay. Use forward migrations for shared data. The test suite runs the migration in an isolated PostgreSQL schema with unique Kafka topics and RabbitMQ queues and removes them afterward.

### Saga rollout

Apply `make migrate migrate-status` before starting the new worker and enabling saga producers. The second migration expands the event type constraint while preserving the existing inbox and attempt history. The worker accepts legacy creation and cancellation records, validates the complete payment context on new creations and accepts cancellation after confirmation at revision 3. A repeated event ID produces one inbox entry and one logical dispatch.

If a rollout fails, pause the worker and retain the expanded constraint and durable rows. Fix forward and restart. The isolated rollback rejects existing saga-only rows rather than discarding them. Run `npm run test-integration` to exercise ordered migrations, unknown event rejection and duplicated payment voids with local dependencies.

### Delivery guarantees

- Kafka group `ps.notification.v1` validates booking creation, confirmation, cancellation and expiry, plus payment authorization, failure and voiding. A single PostgreSQL insert stores both the inbox key and pending work. Duplicates conflict on the event ID and have no additional effect. Invalid events go to the Kafka dead-letter topic with source coordinates and a reason. Recover the original from Kafka within retention. Offsets advance only after durable handling. A database outage triggers bounded retries with jitter, then leaves the record uncommitted.
- The relay locks due rows, publishes persistent jobs to `ps.notification.v1.dispatch`, waits for broker confirmation, and marks them queued. The consumer locks each row before checking state and attempt number. It acknowledges only after the attempt transaction commits. This tolerates repeated publication and redelivery. A simulator receipt uses the event ID as an idempotency key. A future external provider must honor that key to avoid duplicates across a crash after sending.
- Transient failures reschedule in PostgreSQL after one and two seconds plus jitter. Permanent failures and third failures go to `ps.notification.v1.dispatch.dlq`. Malformed RabbitMQ tasks are rejected to the same queue. Inspect `notification_attempts` and the source event before remediation. DLQ entries may repeat across crashes. No automatic replay of dead rows occurs.
- Inspect backlog with `SELECT status, count(*) FROM notifications GROUP BY status`. Run `npm run test-integration` for HTTP, Kafka duplicates, poison routing, retries, and confirmed dead letters. GitHub provisions disposable dependencies and runs the same integration suite inside `npm run check`.

## Required quality checks

Run `npm run check` before pushing. The GitHub **Required quality** job runs
the same checks, followed by the image scan. TypeScript and type-aware ESLint
check source, tests and Vitest configs, including unsafe operations and
unhandled promises. Use `async` and `await` with `try/catch/finally` in place of promise chains. `npm run test:quality` runs unit and integration tests
together with strict rejection handling. V8 coverage must exceed 95% for both lines
and branches (minimum reported value 95.01%) across all source files.

## Currency v1

Use exact uppercase codes from [the shared currency fixture](https://github.com/project-symphony-suite/project-symphony/blob/main/contracts/events/currency-v1.json).
Refresh the local catalog and test fixture together before enabling new codes in producers.
Legacy bookings without payment fields remain valid. Unsupported codes follow the invalid-event path.
