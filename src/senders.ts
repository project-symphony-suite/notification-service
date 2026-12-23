export type Message = {
  recipient: string;
  body: string;
  idempotencyKey?: string;
};
export type DeliveryReceipt = { provider: string; messageId: string };

export interface EmailSender {
  send(message: Message): Promise<DeliveryReceipt>;
}
export interface SmsSender {
  send(message: Message): Promise<DeliveryReceipt>;
}
export interface PushSender {
  send(message: Message): Promise<DeliveryReceipt>;
}

/** Deterministic local adapter used until a real provider is selected. */
export class SimulatorSender implements EmailSender, SmsSender, PushSender {
  constructor(private readonly channel: 'email' | 'sms' | 'push') {}

  send(message: Message): Promise<DeliveryReceipt> {
    if (!message.recipient.trim() || !message.body.trim())
      return Promise.reject(new Error('recipient and body are required'));
    return Promise.resolve({
      provider: `simulator-${this.channel}`,
      messageId:
        message.idempotencyKey ??
        `${this.channel}-${Buffer.from(message.recipient).toString('hex').slice(0, 16)}`,
    });
  }
}

export const senders = {
  email: new SimulatorSender('email') satisfies EmailSender,
  sms: new SimulatorSender('sms') satisfies SmsSender,
  push: new SimulatorSender('push') satisfies PushSender,
};
