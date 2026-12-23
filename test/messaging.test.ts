import { randomUUID } from 'node:crypto';
import { beforeEach, expect, it, vi } from 'vitest';
import { settings, start } from '../src/messaging.js';
import { senders } from '../src/senders.js';
import type { Inbox } from '../src/dispatch.js';

type Delivery = (message: { content: Buffer } | null) => void;
type Handle = (record: {
  topic: string;
  partition: number;
  message: { key: Buffer; value: Buffer; offset: string };
}) => Promise<void>;
const broker = vi.hoisted(() => ({
  consume: vi
    .fn<(name: string, deliver: Delivery) => Promise<{ consumerTag: string }>>()
    .mockResolvedValue({ consumerTag: 'tag' }),
  on: vi.fn<(event: string, listener: () => void) => void>(),
  run: vi.fn<(options: { eachMessage: Handle }) => void>(),
  commitOffsets: vi.fn(),
  ack: vi.fn(),
  nack: vi.fn(),
  sendToQueue:
    vi.fn<
      (
        queue: string,
        body: Buffer,
        options: unknown,
        confirm: (error: unknown) => void,
      ) => void
    >(),
}));
vi.mock('amqplib', () => ({
  default: {
    connect: () => ({
      on: vi.fn(),
      close: vi.fn(),
      createConfirmChannel: () => ({
        ...broker,
        assertQueue: vi.fn(),
        prefetch: vi.fn(),
        cancel: vi.fn(),
        close: vi.fn(),
      }),
    }),
  },
}));
vi.mock('kafkajs', () => ({
  logLevel: { NOTHING: 0 },
  Kafka: class {
    consumer() {
      return {
        connect: vi.fn(),
        disconnect: vi.fn(),
        subscribe: vi.fn(),
        on: vi.fn(),
        events: { CRASH: 'crash' },
        run: broker.run,
        commitOffsets: broker.commitOffsets,
      };
    }
    producer() {
      return { connect: vi.fn(), disconnect: vi.fn() };
    }
  },
}));

const inbox = {
  record: vi.fn<Inbox['record']>(),
  publishNext: vi.fn<Inbox['publishNext']>(),
  deliver: vi.fn<Inbox['deliver']>(),
};
const fail = vi.fn();
beforeEach(() => {
  vi.clearAllMocks();
  inbox.publishNext.mockResolvedValue(false);
});
it('dead-letters malformed tasks, never acknowledges failed work and detects consumer cancellation', async () => {
  inbox.deliver.mockRejectedValueOnce(new Error('transaction failed'));
  const stop = await start(settings, inbox, senders.push, fail);
  try {
    const deliver = broker.consume.mock.calls[0]?.[1];
    if (!deliver) throw new Error('missing delivery handler');
    const bad = { content: Buffer.from('{') };
    deliver(bad);
    expect(broker.nack).toHaveBeenCalledWith(bad, false, false);
    expect(inbox.deliver).not.toHaveBeenCalled();
    deliver({
      content: Buffer.from(
        JSON.stringify({ eventId: randomUUID(), attempt: 1 }),
      ),
    });
    await vi.waitFor(() => {
      expect(fail).toHaveBeenCalledOnce();
    });
    expect(broker.ack).not.toHaveBeenCalled();
    deliver(null);
    expect(fail).toHaveBeenCalledTimes(2);
  } finally {
    await stop();
  }
});
it('leaves Kafka offsets uncommitted after three failed database writes', async () => {
  const id = randomUUID();
  const event = {
    aggregate_id: id,
    event_id: randomUUID(),
    aggregate_type: 'booking',
    event_type: 'booking.created',
    producer: 'booking-service',
    correlation_id: id,
    event_version: 1,
    occurred_at: new Date().toISOString(),
    payload: {
      booking_id: id,
      customer_user_id: randomUUID(),
      property_unit_id: randomUUID(),
      revision: 1,
    },
  };
  inbox.record.mockRejectedValue(new Error('storage offline'));
  const stop = await start(settings, inbox, senders.push, fail);
  try {
    const handle = broker.run.mock.calls[0]?.[0].eachMessage;
    if (!handle) throw new Error('missing Kafka handler');
    await expect(
      handle({
        topic: settings.booking,
        partition: 0,
        message: {
          key: Buffer.from(id),
          value: Buffer.from(JSON.stringify(event)),
          offset: '2',
        },
      }),
    ).rejects.toThrow('storage offline');
    expect(inbox.record).toHaveBeenCalledTimes(3);
    expect(broker.commitOffsets).not.toHaveBeenCalled();
  } finally {
    await stop();
  }
});
it.each(['rejected', 'returned'])(
  'fails the relay when a publish is %s',
  async (mode) => {
    broker.sendToQueue.mockImplementationOnce(
      (_queue, _body, _options, confirm) => {
        if (mode === 'returned') {
          const returned = broker.on.mock.calls.find(
            ([event]) => event === 'return',
          )?.[1];
          if (!returned) throw new Error('no return listener');
          returned();
          confirm(null);
        } else confirm(new Error('nack'));
      },
    );
    inbox.publishNext.mockImplementationOnce(async (queue) => {
      await queue.publish(randomUUID(), 1, false);
      return true;
    });
    const stop = await start(settings, inbox, senders.push, fail);
    try {
      await vi.waitFor(() => {
        expect(fail).toHaveBeenCalledTimes(mode === 'returned' ? 2 : 1);
      });
      expect(broker.sendToQueue).toHaveBeenCalledOnce();
      expect(inbox.publishNext).toHaveBeenCalledOnce();
    } finally {
      await stop();
    }
  },
);

it('fails the relay after five seconds without a broker confirmation', async () => {
  vi.useFakeTimers();
  try {
    inbox.publishNext.mockImplementationOnce(async (queue) => {
      await queue.publish(randomUUID(), 1, false);
      return true;
    });
    const stop = await start(settings, inbox, senders.push, fail);
    try {
      await vi.advanceTimersByTimeAsync(4999);
      expect(fail).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(fail).toHaveBeenCalledOnce();
    } finally {
      await stop();
    }
  } finally {
    vi.useRealTimers();
  }
});
