CREATE TABLE orders (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key text NOT NULL UNIQUE,
  customer_id     text NOT NULL,
  amount_cents    integer NOT NULL CHECK (amount_cents > 0),
  status          text NOT NULL DEFAULT 'CREATED',  -- CREATED -> NOTIFIED | NOTIFY_FAILED
  created_at      timestamptz NOT NULL DEFAULT now(),
  notified_at     timestamptz
);

-- Transactional outbox: written in the same transaction as the order, relayed to Kafka.
-- ponytail: published rows are never pruned; add a nightly DELETE ... WHERE published_at < now() - interval '7 days'.
CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  topic        text NOT NULL,
  key          text NOT NULL,
  payload      jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- One row per processed event: the consumer's idempotency record.
CREATE TABLE notifications (
  event_id   uuid PRIMARY KEY,
  order_id   uuid NOT NULL REFERENCES orders (id),
  status     text NOT NULL,
  attempts   integer NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
