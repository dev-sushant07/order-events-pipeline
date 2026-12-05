import { Inject, Injectable } from '@nestjs/common';
import { randomUUID } from 'crypto';
import { Pool } from 'pg';
import { ORDERS_TOPIC, OrderCreated } from '../shared/config';
import { PG } from '../shared/providers';

export interface CreateOrder {
  customerId: string;
  amountCents: number;
}

@Injectable()
export class OrdersService {
  constructor(@Inject(PG) private readonly pg: Pool) {}

  /** Order row + outbox row in one transaction: no "saved but never published" gap. */
  async create(dto: CreateOrder, idempotencyKey: string) {
    const client = await this.pg.connect();
    try {
      await client.query('BEGIN');
      const inserted = await client.query(
        `INSERT INTO orders (idempotency_key, customer_id, amount_cents) VALUES ($1, $2, $3)
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
        [idempotencyKey, dto.customerId, dto.amountCents],
      );
      if (inserted.rowCount === 0) {
        // Duplicate that got past Redis (e.g. Redis restarted). DB constraint wins.
        await client.query('ROLLBACK');
        const { rows } = await client.query('SELECT * FROM orders WHERE idempotency_key = $1', [idempotencyKey]);
        return rows[0];
      }
      const order = inserted.rows[0];
      const event: OrderCreated = {
        eventId: randomUUID(),
        type: 'order.created',
        orderId: order.id,
        customerId: order.customer_id,
        amountCents: order.amount_cents,
        occurredAt: order.created_at.toISOString(),
      };
      await client.query('INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)', [ORDERS_TOPIC, order.id, event]);
      await client.query('COMMIT');
      return order;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async get(id: string) {
    const { rows } = await this.pg.query('SELECT * FROM orders WHERE id = $1', [id]);
    return rows[0];
  }
}
