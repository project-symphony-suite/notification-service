import { expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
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
  let failure = false;
  try {
    await db.query('CREATE SCHEMA ' + prefix);
    await db.query(
      readFileSync(
        'db/migrations/20261222174500_notification_dispatch.sql',
        'utf8',
      ).split('-- migrate:down')[0] ?? '',
    );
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
      booking = randomUUID();
    const attempts: string[] = [];
    stop = await start(
      config,
      new PostgresInbox(db),
      {
        async send(message) {
          attempts.push(message.idempotencyKey ?? '');
          if (message.idempotencyKey === second) throw new PermanentFailure();
          if (attempts.filter((id) => id === first).length === 1)
            throw new Error('temporary');
          return senders.push.send(message);
        },
      },
      () => {
        failure = true;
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
        revision: 1,
      },
      event_type: 'booking.created',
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
            payload: { ...event.payload, revision: 2 },
          }),
        },
      ],
    });
    for (let n = 0; n < 110; n++) {
      const result = await db.query(
        "SELECT status FROM notifications WHERE status IN ('sent','dead')",
      );
      if (result.rowCount === 2 || failure) break;
      await delay(200);
    }
    expect(failure).toBe(false);
    expect(
      (
        await db.query(
          'SELECT status,attempts FROM notifications ORDER BY status',
        )
      ).rows,
    ).toEqual([
      { status: 'dead', attempts: 1 },
      { status: 'sent', attempts: 2 },
    ]);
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
