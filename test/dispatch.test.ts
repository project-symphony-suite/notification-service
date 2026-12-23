import { it, expect } from 'vitest';
import { randomUUID } from 'node:crypto';
import { send, PermanentFailure } from '../src/dispatch.js';
import { decode } from '../src/events.js';
const id = randomUUID();
const event = {
  eventId: id,
  customerId: randomUUID(),
  eventType: 'booking.created',
};
it('accepts compatible payment fields but rejects mismatched identities and invalid amounts', () => {
  const source = {
    event_id: id,
    aggregate_id: id,
    aggregate_type: 'payment',
    event_type: 'payment.failed',
    producer: 'payment-service',
    event_version: 1,
    correlation_id: id,
    occurred_at: new Date().toISOString(),
    extra: true,
    payload: {
      customer_user_id: id,
      amount_minor: 5,
      currency: 'USD',
      booking_id: id,
      payment_id: id,
    },
  };
  expect(decode('payment', id, JSON.stringify(source))?.eventId).toBe(id);
  expect(decode('payment', randomUUID(), JSON.stringify(source))).toBeNull();
  expect(decode('booking', id, JSON.stringify(source))).toBeNull();
  source.payload.amount_minor = 0;
  expect(decode('payment', id, JSON.stringify(source))).toBeNull();
});
it('distinguishes permanent failures and bounded backoff', async () => {
  const transient = {
    async send() {
      throw new Error();
    },
  };
  const permanent = {
    async send() {
      throw new PermanentFailure();
    },
  };
  expect((await send(event, 1, permanent)).outcome).toBe('dead');
  expect((await send(event, 1, transient)).delay).toBeGreaterThanOrEqual(1000);
  expect((await send(event, 2, transient)).delay).toBeGreaterThanOrEqual(2000);
  expect((await send(event, 3, transient)).outcome).toBe('dead');
});
