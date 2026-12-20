import { describe, expect, it } from 'vitest';
import { senders, type DeliveryReceipt, type Message } from '../src/senders.js';

describe('API gateway scaffold', () => {
  it('runs on the pinned Node toolchain', () => {
    expect(process.version).toMatch(/^v22\./);
  });
});

describe('provider adapter contract', () => {
  const message: Message = { recipient: 'user@example.test', body: 'hello' };

  it.each(Object.entries(senders))(
    '%s simulator returns a stable receipt',
    async (_, sender) => {
      const first: DeliveryReceipt = await sender.send(message);
      const second: DeliveryReceipt = await sender.send(message);
      expect(first).toEqual(second);
      expect(first.provider).toMatch(/^simulator-/);
      expect(first.messageId).toBeTruthy();
    },
  );

  it.each(Object.entries(senders))(
    '%s simulator validates its input',
    async (_, sender) => {
      await expect(
        sender.send({ recipient: '', body: 'hello' }),
      ).rejects.toThrow('recipient and body are required');
    },
  );
});
