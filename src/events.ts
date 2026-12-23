import { z } from 'zod';

const uuid = z.uuid();
const common = z.object({
  event_id: uuid,
  event_version: z.literal(1),
  occurred_at: z.iso.datetime(),
  correlation_id: uuid,
  causation_id: uuid.optional(),
  aggregate_id: uuid,
});
const booking = common.extend({
  aggregate_type: z.literal('booking'),
  producer: z.literal('booking-service'),
  event_type: z.enum(['booking.created', 'booking.cancelled']),
  payload: z.object({
    booking_id: uuid,
    property_unit_id: uuid,
    customer_user_id: uuid,
    revision: z.int(),
  }),
});
const payment = common.extend({
  aggregate_type: z.literal('payment'),
  producer: z.literal('payment-service'),
  event_type: z.enum(['payment.authorized', 'payment.failed']),
  payload: z.object({
    payment_id: uuid,
    booking_id: uuid,
    customer_user_id: uuid,
    amount_minor: z.int().positive(),
    currency: z.string().regex(/^[A-Z]{3}$/),
  }),
});
export type Notification = {
  eventId: string;
  customerId: string;
  eventType: string;
};
export function decode(
  kind: 'booking' | 'payment',
  key: string | undefined,
  value: string | undefined,
): Notification | null {
  if (!value) return null;
  let raw: unknown;
  try {
    raw = JSON.parse(value);
  } catch {
    return null;
  }
  const parsed = z
    .discriminatedUnion('aggregate_type', [booking, payment])
    .safeParse(raw);
  if (!parsed.success) return null;
  const e = parsed.data;
  if (
    e.aggregate_type !== kind ||
    e.aggregate_id !== key ||
    e.correlation_id !== e.payload.booking_id
  )
    return null;
  if (e.aggregate_type === 'booking') {
    if (
      e.aggregate_id !== e.payload.booking_id ||
      e.payload.revision !== (e.event_type === 'booking.created' ? 1 : 2)
    )
      return null;
  } else if (e.aggregate_id !== e.payload.payment_id) return null;
  return {
    eventId: e.event_id,
    eventType: e.event_type,
    customerId: e.payload.customer_user_id,
  };
}
