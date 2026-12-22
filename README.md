# Notification Service

TypeScript/Node.js notification service with health, readiness, metrics, provider-neutral email/SMS/push ports, simulator adapters, and a synchronous HTTP delivery slice. Queue workers and real provider configuration are Phase 5 work; no real provider is contacted.

## Requirements and run

Use Node 22.14.0 and npm 10.9.2. Run `npm ci`, then `npm run dev`. `PORT` defaults to 8080.

`GET /health`, `/ready` and `/metrics` expose process health, process-only readiness and a Prometheus metric. `POST /v1/notifications/send` accepts `{ "channel", "recipient", "body" }` and returns a simulator receipt. Responses include `X-Request-ID`; request logs omit payloads. SIGTERM shuts down gracefully.

## Quality gates

Run `npm run hooks` once, then `npm run check`. The standard commands cover formatting, lint, type checking, unit/adapter contract tests, HTTP integration tests, build and scans (`npm audit` and Gitleaks). Do not bypass Git hooks.

## Container

Build with `docker build -t notification-service:local .`; run with `docker run --rm -p 8080:8080 notification-service:local`.

## Pull request checks

GitHub runs `Required quality` on pull requests and merge groups using `npm run check`. Locally, run the same checks with the dependencies above, then run `bash scripts/scan-image.sh` with Docker running. Docker pulls Trivy 0.69.3 automatically. A high or critical image vulnerability or a scan failure blocks this check. Fix the underlying issue and rerun the checks before merging.
