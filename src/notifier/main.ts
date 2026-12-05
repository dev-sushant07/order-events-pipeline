import 'reflect-metadata';
import { Inject, Injectable, Logger, Module, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import Redis from 'ioredis';
import { Kafka, KafkaMessage } from 'kafkajs';
import { Pool } from 'pg';
import { config, DLQ_TOPIC, ensureTopics, ORDERS_TOPIC, OrderCreated, UPDATES_CHANNEL } from '../shared/config';
import { PG, providers, REDIS } from '../shared/providers';
import { sendNotification } from './provider';
import { runWithRetry } from './retry';

@Injectable()
class NotifierConsumer implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly log = new Logger('Notifier');
  private readonly kafka = new Kafka({ clientId: 'notifier', brokers: config.kafkaBrokers });
  private readonly consumer = this.kafka.consumer({ groupId: 'notifier' });
  private readonly producer = this.kafka.producer();

  constructor(@Inject(PG) private readonly pg: Pool, @Inject(REDIS) private readonly redis: Redis) {}

  async onApplicationBootstrap() {
    await ensureTopics(this.kafka); // else subscribe() could auto-create a 1-partition topic
    await Promise.all([this.consumer.connect(), this.producer.connect()]);
    await this.consumer.subscribe({ topic: ORDERS_TOPIC, fromBeginning: true });
    // One message at a time per partition keeps per-order ordering; 12 partitions run in parallel.
    await this.consumer.run({ partitionsConsumedConcurrently: 12, eachMessage: ({ message }) => this.handle(message) });
  }

  async onModuleDestroy() {
    await this.consumer.disconnect();
    await this.producer.disconnect();
  }

  private async handle(message: KafkaMessage) {
    const event: OrderCreated = JSON.parse(message.value!.toString());
    // Kafka + outbox give at-least-once delivery, so duplicates are expected. Fast-path skip:
    if (await this.redis.exists(`processed:${event.eventId}`)) return;

    // ponytail: in-process retries block this partition for up to ~1.5s; move to delayed retry topics if that hurts.
    const result = await runWithRetry(() => sendNotification(event), { maxAttempts: config.maxAttempts, baseDelayMs: 200 });
    if (result.ok) {
      await this.record(event, 'NOTIFIED', result.attempts);
    } else {
      this.log.warn(`order ${event.orderId} -> DLQ after ${result.attempts} attempt(s): ${result.error}`);
      await this.producer.send({
        topic: DLQ_TOPIC,
        messages: [{ key: event.orderId, value: message.value, headers: { error: result.error, attempts: String(result.attempts) } }],
      });
      await this.record(event, 'NOTIFY_FAILED', result.attempts);
    }
  }

  private async record(event: OrderCreated, status: string, attempts: number) {
    // One statement = atomic. UNIQUE(event_id) makes the write idempotent even if Redis missed the duplicate.
    await this.pg.query(
      `WITH n AS (
         INSERT INTO notifications (event_id, order_id, status, attempts) VALUES ($1, $2, $3, $4)
         ON CONFLICT (event_id) DO NOTHING RETURNING order_id)
       UPDATE orders SET status = $3, notified_at = now() WHERE id IN (SELECT order_id FROM n)`,
      [event.eventId, event.orderId, status, attempts],
    );
    await this.redis.set(`processed:${event.eventId}`, '1', 'EX', 7 * 24 * 3600);
    await this.redis.publish(UPDATES_CHANNEL, JSON.stringify({ orderId: event.orderId, status, attempts }));
  }
}

@Module({ providers: [...providers, NotifierConsumer] })
class NotifierModule {}

async function bootstrap() {
  const app = await NestFactory.createApplicationContext(NotifierModule);
  app.enableShutdownHooks();
}
bootstrap();
