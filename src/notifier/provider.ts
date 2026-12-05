import { config, OrderCreated } from '../shared/config';
import { PermanentError } from './retry';

/**
 * Stand-in for an email/SMS provider. A real one would get event.eventId as its
 * idempotency key, so a re-delivered event never sends twice.
 * - customerId starting with "bounce" -> permanent failure (goes to DLQ)
 * - otherwise fails transiently with probability NOTIFY_FAILURE_RATE
 */
export async function sendNotification(event: OrderCreated): Promise<void> {
  await new Promise((r) => setTimeout(r, 5 + Math.random() * 20));
  if (event.customerId.startsWith('bounce')) throw new PermanentError('recipient rejected');
  if (Math.random() < config.notifyFailureRate) throw new Error('provider timeout');
}
