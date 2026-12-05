import { Inject, Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { Kafka } from 'kafkajs';
import { Pool } from 'pg';
import { config, DLQ_TOPIC, ORDERS_TOPIC } from '../shared/config';
import { PG } from '../shared/providers';

/**
 * Transactional outbox relay: polls unpublished rows and sends them to Kafka.
 * At-least-once: a crash after send but before COMMIT re-sends the batch,
 * so consumers dedupe on eventId.
 * ponytail: polling every 100ms when idle; swap for LISTEN/NOTIFY or Debezium CDC if latency/DB load matters.
 */
@Injectable()
export class OutboxRelay implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly log = new Logger(OutboxRelay.name);
  private readonly kafka = new Kafka({ clientId: 'order-api', brokers: config.kafkaBrokers });
  private readonly producer = this.kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  private running = false;
  private loop?: Promise<void>;

  constructor(@Inject(PG) private readonly pg: Pool) {}

  async onApplicationBootstrap() {
    const admin = this.kafka.admin();
    await admin.connect();
    await admin.createTopics({
      topics: [
        { topic: ORDERS_TOPIC, numPartitions: 12 },
        { topic: DLQ_TOPIC, numPartitions: 1 },
      ],
    });
    await admin.disconnect();
    await this.producer.connect();
    this.running = true;
    this.loop = this.run();
  }

  async onModuleDestroy() {
    this.running = false;
    await this.loop;
    await this.producer.disconnect();
  }

  private async run() {
    while (this.running) {
      const sent = await this.publishBatch().catch((err) => {
        this.log.error(err.message);
        return 0;
      });
      if (sent === 0) await new Promise((r) => setTimeout(r, 100));
    }
  }

  async publishBatch(): Promise<number> {
    const client = await this.pg.connect();
    try {
      await client.query('BEGIN');
      // SKIP LOCKED lets several API replicas relay in parallel without double-sending a row.
      const { rows } = await client.query(
        `SELECT id, topic, key, payload FROM outbox WHERE published_at IS NULL
         ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED`,
      );
      if (rows.length > 0) {
        await this.producer.send({
          topic: ORDERS_TOPIC,
          messages: rows.map((r) => ({ key: r.key, value: JSON.stringify(r.payload) })),
        });
        await client.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1)', [rows.map((r) => r.id)]);
      }
      await client.query('COMMIT');
      return rows.length;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
}
