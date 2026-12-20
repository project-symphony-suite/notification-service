# Notification Service

TypeScript/Node.js operational scaffold for Project Symphony. It exposes health, readiness and metrics endpoints and defines provider-neutral email, SMS and push ports with a deterministic simulator adapter. No real provider or domain notification workflow is enabled.

## Requirements and run

Use Node 22.14.0 and npm 10.9.2. Run `npm ci`, then `npm run dev`. `PORT` defaults to 8080.

`GET /health`, `/ready` and `/metrics` expose process health, process-only readiness and a Prometheus metric. Responses include `X-Request-ID` and requests are logged as JSON. SIGTERM shuts down gracefully.

## Quality gates

Run `npm run hooks` once, then `npm run check`. The standard commands cover formatting, lint, type checking, unit/adapter contract tests, HTTP integration tests, build and scans (`npm audit` and Gitleaks). Do not bypass Git hooks.

## Container

Build with `docker build -t notification-service:local .`; run with `docker run --rm -p 8080:8080 notification-service:local`.
