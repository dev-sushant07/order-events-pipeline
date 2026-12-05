export const config = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://app:app@localhost:5432/orders',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  // Chance that one notification attempt fails with a transient error.
  notifyFailureRate: Number(process.env.NOTIFY_FAILURE_RATE ?? 0.05),
  maxAttempts: Number(process.env.MAX_ATTEMPTS ?? 3),
};

export const ORDERS_TOPIC = 'orders.created';
export const DLQ_TOPIC = 'orders.created.dlq';
export const UPDATES_CHANNEL = 'order-updates';

export interface OrderCreated {
  eventId: string;
  type: 'order.created';
  orderId: string;
  customerId: string;
  amountCents: number;
  occurredAt: string;
}
