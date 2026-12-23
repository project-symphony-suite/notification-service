import { Pool, type PoolClient } from 'pg';
import type { Notification } from './events.js';
import { send, type Inbox, type QueuePort } from './dispatch.js';
import type { PushSender } from './senders.js';

export class PostgresInbox implements Inbox {
  constructor(private readonly pool: Pool) {}
  private async transaction<T>(
    operation: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await operation(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }
  async record(event: Notification) {
    await this.pool.query(
      'INSERT INTO notifications (event_id,event_type,customer_user_id) VALUES ($1,$2,$3) ON CONFLICT (event_id) DO NOTHING',
      [event.eventId, event.eventType, event.customerId],
    );
  }
  async publishNext(queue: QueuePort) {
    return this.transaction(async (client) => {
      const {
        rows: [job],
      } = await client.query<{ event_id: string; attempts: number }>(
        "SELECT event_id,attempts FROM notifications WHERE status='pending' AND next_attempt_at<=now() ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED",
      );
      if (!job) return false;
      await queue.publish(job.event_id, job.attempts + 1, false);
      await client.query(
        "UPDATE notifications SET status='queued' WHERE event_id=$1",
        [job.event_id],
      );
      return true;
    });
  }
  async deliver(
    eventId: string,
    attempt: number,
    sender: PushSender,
    queue: QueuePort,
  ) {
    await this.transaction(async (client) => {
      const {
        rows: [job],
      } = await client.query<{
        customer_user_id: string;
        event_type: string;
        status: string;
        attempts: number;
      }>(
        'SELECT customer_user_id,event_type,status,attempts FROM notifications WHERE event_id=$1 FOR UPDATE',
        [eventId],
      );
      // Redelivery after a committed attempt is harmless, including during a retry delay.
      // A broker delivery may arrive before the publisher commits. Lock by ID first.
      if (!job || job.status !== 'queued' || job.attempts !== attempt - 1)
        return;
      const result = await send(
        {
          eventId,
          customerId: job.customer_user_id,
          eventType: job.event_type,
        },
        attempt,
        sender,
      );
      if (result.outcome === 'dead')
        await queue.publish(eventId, attempt, true);
      await client.query(
        'INSERT INTO notification_attempts (event_id,attempt,outcome) VALUES ($1,$2,$3)',
        [eventId, attempt, result.outcome],
      );
      await client.query(
        "UPDATE notifications SET status=$2, attempts=$3,receipt=$4,next_attempt_at=now()+$5*interval '1 millisecond' WHERE event_id=$1",
        [
          eventId,
          result.outcome === 'retry' ? 'pending' : result.outcome,
          attempt,
          result.receipt,
          result.delay,
        ],
      );
    });
  }
}
