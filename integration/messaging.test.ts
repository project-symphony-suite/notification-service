import { expect, it, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { Kafka, logLevel } from 'kafkajs';
import amqp from 'amqplib';
import { Pool } from 'pg';
import { PostgresInbox } from '../src/postgres.js';
import { settings, start } from '../src/messaging.js';
import { PermanentFailure } from '../src/dispatch.js';
import { senders } from '../src/senders.js';

it('deduplicates Kafka records, retries once and isolates invalid events and permanent delivery failures', async () => {
  const prefix = 'test_' + randomUUID().replaceAll('-', '');
  const config = {
    ...settings,
    booking: prefix + '.booking',
    payment: prefix + '.payment',
    group: prefix + '.notification',
  };
  const topics = [config.booking, config.payment, config.group + '.dlq'];
  const queue = config.group + '.dispatch';
  const db = new Pool({
    connectionString: config.database,
    options: '-c search_path=' + prefix,
    connectionTimeoutMillis: 3000,
  });
  const kafka = new Kafka({
    brokers: config.brokers,
    logLevel: logLevel.NOTHING,
    retry: { retries: 2 },
  });
  const admin = kafka.admin();
  const producer = kafka.producer();
  const rabbit = await amqp.connect(config.rabbit, { timeout: 5000 });
  const channel = await rabbit.createChannel();
  let stop: (() => Promise<void>) | undefined;
  const workerState = { failed: false };
  try {
    await db.query('CREATE SCHEMA ' + prefix);
    for (const file of readdirSync('db/migrations')
      .filter((name) => name.endsWith('.sql'))
      .sort()) {
      const [up] = readFileSync('db/migrations/' + file, 'utf8').split(
        '-- migrate:down',
      );
      if (!up) throw new Error('Missing migration ' + file);
      await db.query(up);
    }
    await expect(
      db.query(
        'INSERT INTO notifications(event_id,event_type,customer_user_id) VALUES ($1,$2,$3)',
        [randomUUID(), 'booking.unknown', randomUUID()],
      ),
    ).rejects.toMatchObject({ constraint: 'notification_event_type' });
    const inbox = new PostgresInbox(db);
    const pending = randomUUID();
    await inbox.record({
      eventId: pending,
      eventType: 'booking.created',
      customerId: randomUUID(),
    });
    const offline = {
      publish: vi
        .fn<() => Promise<void>>()
        .mockRejectedValue(new Error('offline')),
    };
    await expect(inbox.publishNext(offline)).rejects.toThrow('offline');
    await inbox.deliver(pending, 1, senders.push, offline);
    const rolledBack = await db.query<{ status: string; attempts: number }>(
      'SELECT status,attempts FROM notifications WHERE event_id=$1',
      [pending],
    );
    expect(rolledBack.rows).toEqual([{ status: 'pending', attempts: 0 }]);
    await db.query('DELETE FROM notifications WHERE event_id=$1', [pending]);
    await admin.connect();
    await admin.createTopics({
      topics: topics.map((topic) => ({
        topic,
        numPartitions: 1,
        replicationFactor: 1,
      })),
      waitForLeaders: true,
    });
    await producer.connect();
    const first = randomUUID(),
      second = randomUUID(),
      booking = randomUUID(),
      payment = randomUUID(),
      voided = randomUUID();
    const attempts: string[] = [];
    stop = await start(
      config,
      new PostgresInbox(db),
      {
        async send(message) {
          attempts.push(message.idempotencyKey ?? '');
          if (message.idempotencyKey === second) throw new PermanentFailure();
          if (
            message.idempotencyKey === first &&
            attempts.filter((id) => id === first).length === 1
          )
            throw new Error('temporary');
          return senders.push.send(message);
        },
      },
      () => {
        workerState.failed = true;
      },
    );
    const event = {
      aggregate_id: booking,
      aggregate_type: 'booking',
      producer: 'booking-service',
      correlation_id: booking,
      event_version: 1,
      occurred_at: new Date().toISOString(),
      payload: {
        booking_id: booking,
        customer_user_id: randomUUID(),
        property_unit_id: randomUUID(),
        revision: 2,
        payment_id: payment,
      },
      event_type: 'booking.confirmed',
      event_id: first,
    };
    const record = { key: booking, value: JSON.stringify(event) };
    await producer.send({
      topic: config.booking,
      messages: [
        record,
        record,
        { key: booking, value: '{' },
        {
          key: booking,
          value: JSON.stringify({
            ...event,
            event_id: second,
            event_type: 'booking.cancelled',
            payload: { ...event.payload, revision: 3 },
          }),
        },
      ],
    });
    const reversal = {
      key: payment,
      value: JSON.stringify({
        ...event,
        event_id: voided,
        aggregate_id: payment,
        aggregate_type: 'payment',
        producer: 'payment-service',
        event_type: 'payment.voided',
        payload: {
          payment_id: payment,
          customer_user_id: event.payload.customer_user_id,
          booking_id: booking,
          amount_minor: 100,
          currency: 'USD',
        },
      }),
    };
    await producer.send({
      topic: config.payment,
      messages: [reversal, reversal],
    });
    for (let n = 0; n < 110; n++) {
      const result = await db.query(
        "SELECT status FROM notifications WHERE status IN ('sent','dead')",
      );
      if (result.rowCount === 3 || workerState.failed) break;
      await delay(200);
    }
    expect(workerState.failed).toBe(false);
    expect(
      (
        await db.query(
          'SELECT status,attempts FROM notifications ORDER BY status, attempts',
        )
      ).rows,
    ).toEqual([
      { status: 'dead', attempts: 1 },
      { status: 'sent', attempts: 1 },
      { status: 'sent', attempts: 2 },
    ]);
    expect(attempts.filter((id) => id === voided)).toHaveLength(1);
    expect(attempts.filter((id) => id === first)).toHaveLength(2);
    expect((await channel.checkQueue(queue + '.dlq')).messageCount).toBe(1);
    expect(
      (await admin.fetchTopicOffsets(config.group + '.dlq'))[0]?.high,
    ).toBe('1');
  } finally {
    await stop?.();
    await channel.deleteQueue(queue);
    await channel.deleteQueue(queue + '.dlq');
    await rabbit.close();
    await producer.disconnect();
    await admin.deleteTopics({ topics });
    await admin.disconnect();
    await db.query('DROP SCHEMA ' + prefix + ' CASCADE');
    await db.end();
  }
}, 60000);
