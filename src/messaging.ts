import amqp from 'amqplib';
import { Kafka, logLevel } from 'kafkajs';
import { setTimeout as delay } from 'node:timers/promises';
import { z } from 'zod';
import { decode } from './events.js';
import type { Inbox, QueuePort } from './dispatch.js';
import type { PushSender } from './senders.js';

export const settings = {
  brokers: (process.env.KAFKA_BOOTSTRAP_SERVERS ?? 'localhost:9092').split(','),
  rabbit:
    process.env.RABBITMQ_URL ??
    'amqp://symphony:symphony_local_only@127.0.0.1:5672',
  database:
    process.env.NOTIFICATION_DATABASE_URL ??
    'postgres://notification:notification_local_only@127.0.0.1:5432/notification',
  booking: 'ps.booking.v1',
  payment: 'ps.payment.v1',
  group: 'ps.notification.v1',
};
const task = z.object({ eventId: z.uuid(), attempt: z.int().min(1).max(3) });
function parseTask(content: Buffer) {
  try {
    return task.safeParse(JSON.parse(content.toString()) as unknown).data;
  } catch {
    return undefined;
  }
}
async function confirmed(
  channel: amqp.ConfirmChannel,
  queue: string,
  body: Buffer,
) {
  let timer: NodeJS.Timeout | undefined;
  try {
    await new Promise<void>((resolve, reject) => {
      timer = setTimeout(() => {
        reject(new Error('RabbitMQ confirmation timeout'));
      }, 5000);
      channel.sendToQueue(
        queue,
        body,
        { persistent: true, mandatory: true },
        (error: unknown) => {
          if (error) reject(new Error('RabbitMQ rejected message'));
          else resolve();
        },
      );
    });
  } finally {
    clearTimeout(timer);
  }
}
export async function start(
  config: typeof settings,
  inbox: Inbox,
  sender: PushSender,
  onFailure: () => void,
) {
  const kafka = new Kafka({
    clientId: config.group,
    brokers: config.brokers,
    logLevel: logLevel.NOTHING,
    requestTimeout: 5000,
    retry: { retries: 3 },
  });
  const consumer = kafka.consumer({
    groupId: config.group,
    allowAutoTopicCreation: false,
  });
  const poison = kafka.producer({ allowAutoTopicCreation: false });
  const rabbit = await amqp.connect(config.rabbit, { timeout: 5000 });
  let stopping = false;
  const fail = () => {
    if (!stopping) onFailure();
  };
  rabbit.on('error', fail);
  rabbit.on('close', fail);
  const channel = await rabbit.createConfirmChannel();
  channel.on('error', fail);
  channel.on('close', fail);
  let unroutable = false;
  channel.on('return', () => {
    unroutable = true;
    fail();
  });
  const queueName = config.group + '.dispatch';
  const dead = queueName + '.dlq';
  await channel.assertQueue(dead, { durable: true });
  await channel.assertQueue(queueName, {
    durable: true,
    deadLetterExchange: '',
    deadLetterRoutingKey: dead,
  });
  await channel.prefetch(1);
  const queue: QueuePort = {
    async publish(eventId, attempt, isDead) {
      await confirmed(
        channel,
        isDead ? dead : queueName,
        Buffer.from(JSON.stringify({ eventId, attempt })),
      );
      if (unroutable) throw new Error('RabbitMQ message was not routed');
    },
  };
  await poison.connect();
  await consumer.connect();
  await consumer.subscribe({
    topics: [config.booking, config.payment],
    fromBeginning: true,
  });
  consumer.on(consumer.events.CRASH, fail);
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const event = decode(
        topic === config.booking ? 'booking' : 'payment',
        message.key?.toString(),
        message.value?.toString(),
      );
      if (event) {
        for (let retry = 0; ; retry++) {
          try {
            await inbox.record(event);
            break;
          } catch (error) {
            if (retry >= 2) throw error;
            await delay(200 * 2 ** retry + Math.floor(Math.random() * 100));
          }
        }
      } else {
        const source = {
          topic,
          partition,
          offset: message.offset,
          reason: 'invalid_event',
        };
        await poison.send({
          topic: config.group + '.dlq',
          acks: -1,
          messages: [
            {
              key: [topic, partition, message.offset].join(':'),
              value: JSON.stringify(source),
            },
          ],
        });
      }
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
  let active: Promise<void> = Promise.resolve();
  const { consumerTag } = await channel.consume(
    queueName,
    (message) => {
      if (!message) {
        fail();
        return;
      }
      const parsed = parseTask(message.content);
      if (!parsed) {
        channel.nack(message, false, false);
        return;
      }
      active = (async () => {
        try {
          await inbox.deliver(parsed.eventId, parsed.attempt, sender, queue);
          channel.ack(message);
        } catch {
          fail();
        }
      })();
    },
    { noAck: false },
  );
  const relay = async () => {
    try {
      while (!stopping) {
        if (!(await inbox.publishNext(queue))) await delay(150);
      }
    } catch {
      fail();
    }
  };
  const polling = relay();
  return async () => {
    stopping = true;
    await consumer.disconnect();
    await poison.disconnect();
    await polling;
    await channel.cancel(consumerTag);
    await active;
    await channel.close();
    await rabbit.close();
  };
}
