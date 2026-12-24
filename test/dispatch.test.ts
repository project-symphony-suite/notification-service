import { z } from 'zod';
import { readFileSync } from 'node:fs';
import { it, expect } from 'vitest';
import { randomUUID } from 'node:crypto';
import { send, PermanentFailure } from '../src/dispatch.js';
import { decode } from '../src/events.js';
const catalog = z
  .object({ supported: z.array(z.string()), rejected: z.array(z.string()) })
  .parse(
    JSON.parse(
      readFileSync(new URL('./currency-v1.json', import.meta.url), 'utf8'),
    ),
  );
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
  expect(decode('payment', id, undefined)).toBeNull();
  expect(
    decode(
      'payment',
      id,
      JSON.stringify({
        ...source,
        payload: { ...source.payload, payment_id: randomUUID() },
      }),
    ),
  ).toBeNull();
  for (const currency of [...catalog.supported, ...catalog.rejected]) {
    source.payload.currency = currency;
    expect(decode('payment', id, JSON.stringify(source)) !== null).toBe(
      catalog.supported.includes(currency),
    );
  }
  source.payload.currency = 'USD';
  source.payload.amount_minor = 0;
  expect(decode('payment', id, JSON.stringify(source))).toBeNull();
});
it('distinguishes permanent failures and bounded backoff', async () => {
  const transient = {
    send() {
      return Promise.reject(new Error());
    },
  };
  const permanent = {
    send() {
      return Promise.reject(new PermanentFailure());
    },
  };
  expect((await send(event, 1, permanent)).outcome).toBe('dead');
  expect((await send(event, 1, transient)).delay).toBeGreaterThanOrEqual(1000);
  expect((await send(event, 2, transient)).delay).toBeGreaterThanOrEqual(2000);
  expect((await send(event, 3, transient)).outcome).toBe('dead');
});

function booking(
  kind: string,
  revision: number,
  fields: Record<string, unknown>,
) {
  const source = {
    event_id: randomUUID(),
    aggregate_id: id,
    aggregate_type: 'booking',
    producer: 'booking-service',
    event_version: 1,
    occurred_at: new Date().toISOString(),
    correlation_id: id,
    event_type: kind,
    payload: {
      booking_id: id,
      property_unit_id: randomUUID(),
      customer_user_id: randomUUID(),
      revision,
      ...fields,
    },
  };
  return decode('booking', id, JSON.stringify(source));
}

it('accepts legacy events and complete creation details, rejects partial or invalid values', () => {
  const fields = {
    payment_id: randomUUID(),
    amount_minor: 100,
    currency: 'USD',
    expires_at: '2030-01-01T12:00:00Z',
  };
  expect(booking('booking.created', 1, {})).not.toBeNull();
  expect(booking('booking.cancelled', 2, {})).not.toBeNull();
  expect(booking('booking.created', 1, fields)).not.toBeNull();
  for (const currency of [...catalog.supported, ...catalog.rejected]) {
    expect(
      booking('booking.created', 1, { ...fields, currency }) !== null,
    ).toBe(catalog.supported.includes(currency));
  }
  for (const key of Object.keys(fields)) {
    expect(
      booking('booking.created', 1, { ...fields, [key]: undefined }),
    ).toBeNull();
  }
  for (const invalid of [
    { amount_minor: 0 },
    { amount_minor: 9007199254740992 },
    { currency: 'usd' },
    { expires_at: 'yesterday' },
  ]) {
    expect(booking('booking.created', 1, { ...fields, ...invalid })).toBeNull();
  }
});

it('accepts confirmation, expiry and compensation only at the expected revisions', () => {
  const payment = { payment_id: randomUUID() };
  for (const kind of ['booking.confirmed', 'booking.expired']) {
    expect(booking(kind, 2, payment)).not.toBeNull();
    expect(booking(kind, 2, {})).toBeNull();
    expect(booking(kind, 3, payment)).toBeNull();
  }
  expect(booking('booking.cancelled', 2, payment)).not.toBeNull();
  expect(booking('booking.cancelled', 3, payment)).not.toBeNull();
  expect(booking('booking.cancelled', 3, {})).toBeNull();
  expect(booking('booking.cancelled', 1, payment)).toBeNull();
});
