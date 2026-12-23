import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from 'node:http';
import { callbackify } from 'node:util';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { randomUUID } from 'node:crypto';
import { senders } from './senders.js';

/** Composition root: simulator adapters are selected until explicit provider configuration exists. */
export const adapters = senders;

const port = Number(process.env.PORT ?? '8080');
if (!Number.isInteger(port) || port < 1 || port > 65535)
  throw new Error('PORT must be 1..65535');

export function buildServer() {
  return createServer((request: IncomingMessage, response: ServerResponse) => {
    const requestId = randomUUID();
    request.on('error', () => {
      response.destroy();
    });
    const path = URL.parse(request.url ?? '/', 'http://localhost')?.pathname;
    if (!path) {
      response.writeHead(400);
      response.end();
      return;
    }
    response.setHeader('X-Request-ID', requestId);
    response.setHeader('Content-Type', 'application/json; charset=utf-8');
    const result =
      path === '/health'
        ? { status: 'ok' }
        : path === '/ready'
          ? { status: 'ready' }
          : undefined;
    if (request.method === 'POST' && path === '/v1/notifications/send') {
      const chunks: Buffer[] = [];
      let size = 0;
      request.on('data', (chunk: Buffer) => {
        size += chunk.length;
        if (size <= 8192) chunks.push(chunk);
      });
      const deliver = callbackify(async () => {
        try {
          if (size > 8192) {
            response.statusCode = 413;
            response.end(JSON.stringify({ error: 'request_too_large' }));
            return;
          }
          const input: unknown = JSON.parse(
            Buffer.concat(chunks).toString('utf8'),
          );
          if (
            typeof input !== 'object' ||
            input === null ||
            !('channel' in input) ||
            !('recipient' in input) ||
            !('body' in input) ||
            typeof input.channel !== 'string' ||
            typeof input.recipient !== 'string' ||
            typeof input.body !== 'string' ||
            !input.recipient.trim() ||
            !input.body.trim() ||
            input.recipient.length > 320 ||
            input.body.length > 4000
          ) {
            response.statusCode = 400;
            response.end(JSON.stringify({ error: 'invalid_notification' }));
            return;
          }
          if (
            input.channel !== 'email' &&
            input.channel !== 'sms' &&
            input.channel !== 'push'
          ) {
            response.statusCode = 400;
            response.end(JSON.stringify({ error: 'unsupported_channel' }));
            return;
          }
          try {
            const receipt = await senders[input.channel].send({
              recipient: input.recipient,
              body: input.body,
            });
            response.statusCode = 202;
            response.end(JSON.stringify({ status: 'accepted', ...receipt }));
          } catch {
            response.statusCode = 503;
            response.end(JSON.stringify({ error: 'provider_unavailable' }));
          }
        } catch {
          response.statusCode = 400;
          response.end(JSON.stringify({ error: 'invalid_json' }));
        }
      });
      request.on('end', () => {
        deliver((error: unknown) => {
          if (error) response.destroy();
        });
      });
      return;
    }
    const status = result ? 200 : path === '/metrics' ? 200 : 404;
    response.statusCode = status;
    if (path === '/metrics') {
      response.setHeader('Content-Type', 'text/plain; version=0.0.4');
      response.end('notification_service_up 1\n');
    } else
      response.end(
        JSON.stringify(result ?? { error: 'not_found', request_id: requestId }),
      );
    process.stdout.write(
      `${JSON.stringify({ level: 'info', request_id: requestId, method: request.method, path, status })}\n`,
    );
  });
}
if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(resolve(process.argv[1])).href
) {
  const server = buildServer();
  server.listen(port, '0.0.0.0');
  process.on('SIGTERM', () => server.close(() => process.exit(0)));
}
