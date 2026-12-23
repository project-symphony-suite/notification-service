import type { PushSender } from './senders.js';
import type { Notification } from './events.js';

export interface QueuePort {
  publish(eventId: string, attempt: number, dead: boolean): Promise<void>;
}
export interface Inbox {
  record(event: Notification): Promise<void>;
  publishNext(queue: QueuePort): Promise<boolean>;
  deliver(
    eventId: string,
    attempt: number,
    sender: PushSender,
    queue: QueuePort,
  ): Promise<void>;
}
export class PermanentFailure extends Error {}
export async function send(
  event: Notification,
  attempt: number,
  sender: PushSender,
) {
  try {
    const receipt = await sender.send({
      recipient: event.customerId,
      body: event.eventType,
      idempotencyKey: event.eventId,
    });
    return { outcome: 'sent' as const, receipt: receipt.messageId, delay: 0 };
  } catch (error) {
    if (error instanceof PermanentFailure || attempt >= 3)
      return { outcome: 'dead' as const, receipt: null, delay: 0 };
    return {
      outcome: 'retry' as const,
      receipt: null,
      delay: 2 ** (attempt - 1) * 1000 + Math.floor(Math.random() * 250),
    };
  }
}
