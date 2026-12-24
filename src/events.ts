import { z } from 'zod';

const supported = new Set(
  'AED AFN ALL AMD AOA ARS AUD AWG AZN BAM BBD BDT BHD BIF BMD BND BOB BRL BSD BTN BWP BYN BZD CAD CDF CHF CLP CNY COP CRC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SOS SRD SSP STN SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS VED VES VND VUV WST XAF XCD XCG XOF XPF YER ZAR ZMW ZWG'.split(
    ' ',
  ),
);
const currency = z.string().refine((code) => supported.has(code));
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
  event_type: z.enum([
    'booking.created',
    'booking.cancelled',
    'booking.confirmed',
    'booking.expired',
  ]),
  payload: z.object({
    booking_id: uuid,
    property_unit_id: uuid,
    customer_user_id: uuid,
    revision: z.int(),
    payment_id: uuid.optional(),
    amount_minor: z.int().positive().optional(),
    currency: currency.optional(),
    expires_at: z.iso.datetime().optional(),
  }),
});
const payment = common.extend({
  aggregate_type: z.literal('payment'),
  producer: z.literal('payment-service'),
  event_type: z.enum([
    'payment.authorized',
    'payment.failed',
    'payment.voided',
  ]),
  payload: z.object({
    payment_id: uuid,
    booking_id: uuid,
    customer_user_id: uuid,
    amount_minor: z.int().positive(),
    currency,
  }),
});
function validBooking(event: z.infer<typeof booking>): boolean {
  const { revision, payment_id, currency, amount_minor, expires_at } =
    event.payload;
  const fields = [payment_id, currency, amount_minor, expires_at];
  const legacy = fields.every((value) => value === undefined);
  if (event.event_type === 'booking.created') {
    return (
      revision === 1 && (legacy || fields.every((value) => value !== undefined))
    );
  }
  if (event.event_type === 'booking.cancelled') {
    if (legacy) return revision === 2;
    return payment_id !== undefined && (revision === 2 || revision === 3);
  }
  return revision === 2 && payment_id !== undefined;
}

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
    if (e.aggregate_id !== e.payload.booking_id || !validBooking(e))
      return null;
  } else if (e.aggregate_id !== e.payload.payment_id) return null;
  return {
    eventId: e.event_id,
    eventType: e.event_type,
    customerId: e.payload.customer_user_id,
  };
}
