import { IncomingMessage, ServerResponse } from 'node:http';
import { Socket } from 'node:net';
import { once } from 'node:events';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { buildServer, adapters } from '../src/server.js';
const server = buildServer();
let url = '';
beforeAll(async () => {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('no TCP address');
  url = 'http://127.0.0.1:' + String(addr.port);
});
afterAll(async () => {
  await server[Symbol.asyncDispose]();
});
const send = (body: string) =>
  fetch(url + '/v1/notifications/send', { method: 'POST', body });
const message = { recipient: 'user', body: 'hello', channel: 'sms' };
it('rejects malformed, oversized and unsupported requests', async () => {
  for (const body of [
    '{',
    'null',
    '{}',
    JSON.stringify({ ...message, recipient: ' ' }),
    ...['constructor', '__proto__', 'toString'].map((channel) =>
      JSON.stringify({ ...message, channel }),
    ),
  ])
    expect((await send(body)).status).toBe(400);
  expect((await send('x'.repeat(8193))).status).toBe(413);
});
it('handles provider failures and accepts subsequent requests', async () => {
  const spy = vi
    .spyOn(adapters.sms, 'send')
    .mockRejectedValueOnce(new Error('offline'));
  try {
    expect((await send(JSON.stringify(message))).status).toBe(503);
    expect((await send(JSON.stringify(message))).status).toBe(202);
  } finally {
    spy.mockRestore();
  }
});
it('reports health and handles unknown routes', async () => {
  for (const path of ['/ready', '/health', '/metrics'])
    expect((await fetch(url + path)).status).toBe(200);
  expect((await fetch(url + '/other')).status).toBe(404);
});

it('rejects an invalid port before opening a listener', async () => {
  vi.stubEnv('PORT', '65536');
  vi.resetModules();
  try {
    await expect(import('../src/server.js')).rejects.toThrow(
      'PORT must be 1..65535',
    );
  } finally {
    vi.unstubAllEnvs();
    vi.resetModules();
  }
});

it('rejects unparseable paths and destroys disconnected responses', () => {
  const socket = new Socket();
  try {
    const request = new IncomingMessage(socket);
    request.url = 'http://[';
    const response = new ServerResponse(request);
    server.emit('request', request, response);
    expect(response.statusCode).toBe(400);
    expect(response.writableEnded).toBe(true);
    request.emit('error', new Error('aborted'));
    expect(response.destroyed).toBe(true);
  } finally {
    socket.destroy();
  }
});

it('treats a missing URL as the root rather than serving health', () => {
  const socket = new Socket();
  try {
    const request = new IncomingMessage(socket);
    delete request.url;
    const response = new ServerResponse(request);
    server.emit('request', request, response);
    expect(response.statusCode).toBe(404);
    expect(response.writableEnded).toBe(true);
  } finally {
    socket.destroy();
  }
});

it('destroys the response when even the error reply cannot be written', async () => {
  const socket = new Socket();
  try {
    const request = new IncomingMessage(socket);
    request.url = '/v1/notifications/send';
    request.method = 'POST';
    const response = new ServerResponse(request);
    vi.spyOn(response, 'end').mockImplementationOnce(() => {
      throw new Error('write failed');
    });
    server.emit('request', request, response);
    request.emit('data', Buffer.from('{'));
    request.emit('end');
    await vi.waitFor(() => {
      expect(response.destroyed).toBe(true);
    });
    expect(response.statusCode).toBe(400);
  } finally {
    socket.destroy();
  }
});
