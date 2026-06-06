# RabbitMQ in This Project — A Beginner's Guide

This document explains how RabbitMQ is set up and used in the **ms-learning** microservices lab. It is written for someone new to RabbitMQ who wants to understand not just the basics, but how messaging is handled in a production-minded way — and where this learning project intentionally stops short of full production.

---

## Table of Contents

1. [Why RabbitMQ Is Here](#1-why-rabbitmq-is-here)
2. [RabbitMQ Concepts (Quick Primer)](#2-rabbitmq-concepts-quick-primer)
3. [Infrastructure: How RabbitMQ Runs](#3-infrastructure-how-rabbitmq-runs)
4. [The Big Picture: Event Flow](#4-the-big-picture-event-flow)
5. [Connection Layer](#5-connection-layer)
6. [Topology: Exchanges, Queues, Bindings](#6-topology-exchanges-queues-bindings)
7. [Publishing Events (Transactional Outbox)](#7-publishing-events-transactional-outbox)
8. [Consuming Events (Retries, DLQ, Idempotency)](#8-consuming-events-retries-dlq-idempotency)
9. [How Each Service Uses RabbitMQ](#9-how-each-service-uses-rabbitmq)
10. [Observability and Debugging](#10-observability-and-debugging)
11. [Production Practices Used in This Project](#11-production-practices-used-in-this-project)
12. [Gaps: What Real Production Would Add](#12-gaps-what-real-production-would-add)
13. [Hands-On Experiments](#13-hands-on-experiments)

---

## 1. Why RabbitMQ Is Here

This project models three microservices that communicate **asynchronously** via events:

| Service | Role |
|---------|------|
| **order-service** | Creates orders, orchestrates a saga |
| **inventory-service** | Reserves or rejects stock |
| **notification-service** | Sends email/SMS notifications |

Instead of calling each other over HTTP (which couples services and fails if one is down), they publish **domain events** to RabbitMQ. Other services subscribe to the events they care about.

Example saga:

```
POST /orders
    → OrderCreated event
        → inventory-service reserves stock
            → InventoryReserved or InventoryRejected
                → order-service confirms or fails order
                    → OrderConfirmed or OrderFailed
                        → notification-service sends email/SMS
```

RabbitMQ is the **message broker** in the middle: it receives messages, routes them to the right queues, and delivers them to consumers.

---

## 2. RabbitMQ Concepts (Quick Primer)

Think of RabbitMQ like a post office:

| Concept | What it is | In this project |
|---------|------------|-----------------|
| **Producer** | Sends messages | Services via `OutboxService` |
| **Consumer** | Receives and processes messages | Each service's `startEventConsumer` |
| **Exchange** | Routes messages to queues based on rules | `learning.events`, `learning.retry`, `learning.dlx` |
| **Queue** | Buffer that holds messages until consumed | `inventory-service.events`, etc. |
| **Binding** | Link between exchange and queue (with a routing key pattern) | `order.created` → `inventory-service.events` |
| **Routing key** | Label on a message that the exchange uses to decide where to send it | `order.created`, `inventory.reserved`, … |
| **Ack (acknowledge)** | Consumer tells RabbitMQ "I'm done, remove the message" | `channel.ack(msg)` |
| **Nack** | Consumer rejects a message | Used on parse errors |
| **Prefetch** | Max unacked messages per consumer | Default `10` via `RABBITMQ_PREFETCH` |
| **DLQ (Dead Letter Queue)** | Queue for messages that failed permanently | `*.events.dlq` |
| **Durable** | Survives broker restart | All exchanges and queues are durable |

This project uses a **topic exchange**, which routes messages when the routing key matches a binding pattern (here, exact matches like `order.created`).

---

## 3. Infrastructure: How RabbitMQ Runs

RabbitMQ runs as a Docker container defined in `docker-compose.yml`:

```yaml
rabbitmq:
  image: rabbitmq:3.13-management-alpine
  ports:
    - "5672:5672"    # AMQP protocol (what your apps use)
    - "15672:15672"  # Management UI (browser)
  environment:
    RABBITMQ_DEFAULT_USER: guest
    RABBITMQ_DEFAULT_PASS: guest
  healthcheck:
    test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
```

Each microservice gets RabbitMQ connection settings via environment variables:

```yaml
RABBITMQ_HOST: rabbitmq
RABBITMQ_PORT: 5672
RABBITMQ_USER: guest
RABBITMQ_PASSWORD: guest
RABBITMQ_MAX_RETRIES: "3"
RABBITMQ_BACKOFF_BASE_MS: "1000"
```

Services wait for RabbitMQ to be healthy before starting (`depends_on: condition: service_healthy`).

**Management UI:** Open http://localhost:15672 (guest/guest) to see exchanges, queues, message rates, and DLQ contents.

---

## 4. The Big Picture: Event Flow

Here is what happens when you `POST /orders`:

```
┌─────────────┐     DB transaction      ┌──────────────┐
│ order-service│ ──────────────────────►│ orders table │
│             │     + outbox row        │ outbox table │
└──────┬──────┘                         └──────────────┘
       │
       │ OutboxService polls every 500ms
       ▼
┌─────────────────┐   routing key:     ┌──────────────────────┐
│ learning.events │ ─ order.created ─► │ inventory-service    │
│   (exchange)    │                    │     .events (queue)  │
└─────────────────┘                    └──────────┬───────────┘
                                                │
                                                ▼
                                     inventory-service handler
                                     (reserve stock, write outbox)
                                                │
       ┌────────────────────────────────────────┘
       ▼
┌─────────────────┐  routing key:          ┌─────────────────┐
│ learning.events │ ─ inventory.reserved ─►│ order-service   │
│                 │  or inventory.rejected │   .events       │
└─────────────────┘                        └────────┬────────┘
                                                    │
                                                    ▼
                                          order confirms/fails
                                                    │
       ┌────────────────────────────────────────────┘
       ▼
┌─────────────────┐  routing key:          ┌──────────────────────┐
│ learning.events │ ─ order.confirmed ───► │ notification-service │
│                 │  or order.failed       │       .events        │
└─────────────────┘                        └──────────────────────┘
```

Every arrow across services goes through RabbitMQ. Nothing calls another service's HTTP API for saga steps.

---

## 5. Connection Layer

All RabbitMQ wiring lives in the shared package. Connection logic is in `shared/src/rabbitmq-connection.ts`.

### Building the connection URL

```typescript
export function getRabbitUrl(): string {
  return (
    process.env.RABBITMQ_URL ||
    `amqp://${process.env.RABBITMQ_USER || 'guest'}:${process.env.RABBITMQ_PASSWORD || 'guest'}@${process.env.RABBITMQ_HOST || 'localhost'}:${process.env.RABBITMQ_PORT || '5672'}`
  );
}
```

You can set `RABBITMQ_URL` as a single string, or compose it from `HOST`, `PORT`, `USER`, `PASSWORD`.

### Connecting with retry (startup resilience)

Services don't crash immediately if RabbitMQ isn't ready. The connector retries up to 30 times with a 2-second delay:

```typescript
export async function connectRabbit(
  maxAttempts = 30,
  delayMs = 2000,
): Promise<ChannelModel> {
  if (connection) return connection;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      connection = await amqp.connect(getRabbitUrl());
      connection.on('close', () => { connection = null; });
      connection.on('error', () => { connection = null; });
      return connection;
    } catch (err) {
      if (attempt === maxAttempts) throw err;
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  throw new Error('Failed to connect to RabbitMQ');
}
```

**Production note:** This handles *startup* ordering (Docker Compose healthchecks). It does not automatically reconnect mid-flight if the connection drops after startup — see [Gaps](#12-gaps-what-real-production-would-add).

### Creating a channel

A **channel** is a lightweight connection inside the TCP connection. Each service creates one channel, sets prefetch, and declares topology:

```typescript
export async function createChannel(setupTopology = true): Promise<Channel> {
  const conn = await connectRabbit();
  const channel = await conn.createChannel();
  await channel.prefetch(
    parseInt(process.env.RABBITMQ_PREFETCH || '10', 10),
  );
  if (setupTopology) {
    await declareTopology(channel);
  }
  return channel;
}
```

**Prefetch (`10`):** RabbitMQ will deliver at most 10 unacknowledged messages to this consumer at a time. This prevents one slow consumer from hoarding thousands of messages and gives fair distribution when you scale to multiple consumers.

Each NestJS service injects this channel via a `RabbitModule`:

```typescript
{
  provide: RABBIT_CHANNEL,
  useFactory: async () => createChannel(true),
}
```

---

## 6. Topology: Exchanges, Queues, Bindings

Topology is declared in `shared/src/rabbitmq-topology.ts` and run automatically when any service starts.

### Exchanges

Three topic exchanges, all **durable** (survive broker restart):

| Exchange | Purpose |
|----------|---------|
| `learning.events` | Main event bus — all domain events |
| `learning.retry` | Holds failed messages waiting for retry |
| `learning.dlx` | Dead letter exchange — permanently failed messages |

Defined in `shared/src/events.ts`:

```typescript
export const EXCHANGE_EVENTS = 'learning.events';
export const EXCHANGE_DLX = 'learning.dlx';
export const EXCHANGE_RETRY = 'learning.retry';
```

### Routing keys and event types

Each event type maps to a routing key:

```typescript
export const ROUTING_KEYS = {
  ORDER_CREATED: 'order.created',
  INVENTORY_RESERVED: 'inventory.reserved',
  INVENTORY_REJECTED: 'inventory.rejected',
  ORDER_CONFIRMED: 'order.confirmed',
  ORDER_FAILED: 'order.failed',
} as const;

export const EVENT_TYPE_TO_ROUTING: Record<EventType, string> = {
  OrderCreated: ROUTING_KEYS.ORDER_CREATED,
  InventoryReserved: ROUTING_KEYS.INVENTORY_RESERVED,
  // ...
};
```

### Per-service queue triplets

Every service gets **three queues**:

| Queue suffix | Role |
|--------------|------|
| `{service}.events` | Main work queue |
| `{service}.events.retry` | Retry holding area |
| `{service}.events.dlq` | Dead letter queue |

Bindings define which events each service receives:

```typescript
export const SERVICE_QUEUE_CONFIG = {
  'order-service': {
    main: 'order-service.events',
    retry: 'order-service.events.retry',
    dlq: 'order-service.events.dlq',
    bindings: ['inventory.reserved', 'inventory.rejected'],
  },
  'inventory-service': {
    main: 'inventory-service.events',
    retry: 'inventory-service.events.retry',
    dlq: 'inventory-service.events.dlq',
    bindings: ['order.created'],
  },
  'notification-service': {
    main: 'notification-service.events',
    retry: 'notification-service.events.retry',
    dlq: 'notification-service.events.dlq',
    bindings: ['order.confirmed', 'order.failed'],
  },
};
```

### Declaring topology

```typescript
export async function declareTopology(channel: Channel): Promise<void> {
  await channel.assertExchange(EXCHANGE_EVENTS, 'topic', { durable: true });
  await channel.assertExchange(EXCHANGE_DLX, 'topic', { durable: true });
  await channel.assertExchange(EXCHANGE_RETRY, 'topic', { durable: true });

  for (const config of Object.values(SERVICE_QUEUE_CONFIG)) {
    // DLQ
    await channel.assertQueue(config.dlq, { durable: true });
    await channel.bindQueue(config.dlq, EXCHANGE_DLX, config.main);

    // Retry queue
    await channel.assertQueue(config.retry, { durable: true });
    await channel.bindQueue(config.retry, EXCHANGE_RETRY, config.main);

    // Main queue — messages that fail processing go to DLX
    await channel.assertQueue(config.main, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': EXCHANGE_DLX,
        'x-dead-letter-routing-key': config.main,
      },
    });

    // Subscribe to relevant routing keys
    for (const routingKey of config.bindings) {
      await channel.bindQueue(config.main, EXCHANGE_EVENTS, routingKey);
    }
  }
}
```

**Why three exchanges instead of one?** Separating main, retry, and DLQ traffic keeps concerns clear. The retry dispatcher reads from the retry queue and republishes to the main exchange after a backoff delay. The DLQ is for messages that exhausted all retries.

---

## 7. Publishing Events (Transactional Outbox)

### The problem

If you publish to RabbitMQ *inside* a database transaction and the DB commits but RabbitMQ is down, you lose the message. If RabbitMQ succeeds but the DB rolls back, you send a ghost event.

### The solution: Transactional Outbox

This project never publishes directly from business logic. Instead:

1. **Write the event to an `outbox` table in the same DB transaction** as the business data.
2. A background **outbox publisher** polls unpublished rows and sends them to RabbitMQ.

This guarantees: if the order exists in the DB, the event will eventually be published.

### Outbox table schema

```sql
CREATE TABLE IF NOT EXISTS outbox (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_type VARCHAR(50) NOT NULL,
  routing_key VARCHAR(100) NOT NULL,
  payload JSONB NOT NULL,
  correlation_id UUID NOT NULL,
  published_at TIMESTAMPTZ,          -- NULL = not yet published
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_outbox_unpublished ON outbox (created_at)
  WHERE published_at IS NULL;
```

### Inserting into the outbox (inside a transaction)

From `services/order-service/src/orders.service.ts` — creating an order:

```typescript
await client.query('BEGIN');

// 1. Insert order
const orderResult = await client.query(
  `INSERT INTO orders (product_id, quantity, status, correlation_id)
   VALUES ($1, $2, 'PENDING', $3) RETURNING id`,
  [dto.productId, dto.quantity, correlationId],
);

// 2. Create domain event
const event = createEvent<OrderCreatedPayload>(
  'OrderCreated',
  correlationId,
  { orderId, productId: dto.productId, quantity: dto.quantity },
);

// 3. Insert into outbox — SAME transaction
await this.outbox.insert(client, event);

// 4. Update order status
await client.query(
  `UPDATE orders SET status = 'INVENTORY_REQUESTED' WHERE id = $1`,
  [orderId],
);

await client.query('COMMIT');
// RabbitMQ is NOT touched here
```

The outbox insert (`shared/src/outbox.service.ts`):

```typescript
async insert(client: { query: Pool['query'] }, event: DomainEvent): Promise<void> {
  const routingKey = EVENT_TYPE_TO_ROUTING[event.eventType as EventType];
  await client.query(
    `INSERT INTO outbox (event_type, routing_key, payload, correlation_id)
     VALUES ($1, $2, $3::jsonb, $4)`,
    [event.eventType, routingKey, JSON.stringify(event), event.correlationId],
  );
}
```

### Background publisher

Started when each service boots (`rabbit.module.ts`):

```typescript
onModuleInit() {
  this.orders.getOutbox().startPublisher(async () => this.channel);
  // ...
}
```

The publisher polls every 500ms (`OUTBOX_POLL_INTERVAL_MS`):

```typescript
async publishPending(getChannel: () => Promise<Channel>): Promise<number> {
  const pending = await this.pool.query(
    `SELECT id, event_type, routing_key, payload, correlation_id
     FROM outbox
     WHERE published_at IS NULL
     ORDER BY created_at ASC
     LIMIT 50`,
  );

  for (const row of pending.rows) {
    const ok = channel.publish(
      EXCHANGE_EVENTS,
      row.routing_key,
      Buffer.from(JSON.stringify(event)),
      {
        persistent: true,           // survive broker restart
        contentType: 'application/json',
        headers: {
          eventId: event.eventId,
          correlationId: event.correlationId,
          eventType: event.eventType,
        },
      },
    );

    if (!ok) break;  // backpressure — channel buffer full

    await this.pool.query(
      `UPDATE outbox SET published_at = NOW() WHERE id = $1`,
      [row.id],
    );
  }
}
```

**Key behaviors:**

- **`persistent: true`** — message is written to disk on the broker, not just kept in memory.
- **Graceful degradation** — if RabbitMQ is down, publishing is skipped; rows stay unpublished and are retried on the next poll.
- **Backpressure** — if `channel.publish` returns `false` (buffer full), polling stops and resumes next cycle.

---

## 8. Consuming Events (Retries, DLQ, Idempotency)

Consumer logic lives in `shared/src/event-consumer.ts` and is shared by all services.

### Registering handlers

Each service defines a map of event type → handler function. From `services/inventory-service/src/rabbit.module.ts`:

```typescript
void startEventConsumer(
  this.channel,
  {
    OrderCreated: async (event: DomainEvent) => {
      await this.inventory.handleOrderCreated(
        event.payload as OrderCreatedPayload,
        event.correlationId,
      );
    },
  },
  {
    serviceName: 'inventory-service',
    queueName: this.config.main,
    retryQueueName: this.config.retry,
    dlqQueueName: this.config.dlq,
    pool: this.pool,
    logger: this.logger,
    metrics: this.metrics,
  },
);
```

### Consumer processing pipeline

When a message arrives on the main queue:

```
1. Parse JSON → DomainEvent
2. Find handler for event.eventType
3. Check processed_events table (idempotency)
4. Run handler (business logic)
5. Mark event as processed in DB
6. ACK message to RabbitMQ
```

Core loop from `event-consumer.ts`:

```typescript
await channel.consume(options.queueName, (msg) => {
  void (async () => {
    event = parseEvent(msg);
    const handler = handlers[event.eventType];

    // Idempotency check
    const already = await isEventProcessed(options.pool, event.eventId);
    if (already) {
      channel.ack(msg);
      return;
    }

    await handler(event);
    await markEventProcessed(options.pool, event);
    channel.ack(msg);
  })();
});
```

### Idempotency (at-least-once delivery)

RabbitMQ guarantees **at-least-once** delivery: a message might be delivered more than once (e.g., consumer crashes after processing but before ACK). This project handles that with a `processed_events` table:

```sql
CREATE TABLE processed_events (
  event_id UUID PRIMARY KEY,
  event_type VARCHAR(50) NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

```typescript
export async function isEventProcessed(pool: Pool, eventId: string): Promise<boolean> {
  const result = await pool.query(
    `SELECT 1 FROM processed_events WHERE event_id = $1`,
    [eventId],
  );
  return (result.rowCount ?? 0) > 0;
}
```

If the same `eventId` arrives again, the consumer skips it and ACKs — no double stock deduction, no duplicate notifications.

### Retry with exponential backoff

When a handler throws, the consumer does **not** immediately nack-and-requeue (which causes tight retry loops). Instead:

```
Failure → publish to learning.retry exchange → retry queue
         → retry dispatcher waits (exponential backoff)
         → republish to learning.events with original routing key
         → main queue → try again
```

Retry logic:

```typescript
if (retryCount < maxRetries) {
  const nextRetry = retryCount + 1;
  channel.publish(EXCHANGE_RETRY, options.queueName, msg.content, {
    persistent: true,
    headers: {
      'x-retry-count': nextRetry,
      'x-original-routing-key': msg.fields.routingKey,
    },
  });
  channel.ack(msg);  // remove from main queue
}
```

The **retry dispatcher** (runs in parallel per service):

```typescript
export async function startRetryDispatcher(channel, options) {
  await channel.consume(options.retryQueueName, (msg) => {
    const retryCount = getRetryCount(msg);
    const backoffMs =
      parseInt(process.env.RABBITMQ_BACKOFF_BASE_MS || '1000', 10) *
      Math.pow(2, Math.max(0, retryCount - 1));

    await sleep(backoffMs);  // 1s, 2s, 4s, ...

    channel.publish(EXCHANGE_EVENTS, routingKey, msg.content, {
      persistent: true,
      headers: { 'x-retry-count': retryCount },
    });
    channel.ack(msg);
  });
}
```

With `RABBITMQ_MAX_RETRIES=3` and `RABBITMQ_BACKOFF_BASE_MS=1000`:

| Attempt | Wait before retry |
|---------|-------------------|
| 1st failure | 1 second |
| 2nd failure | 2 seconds |
| 3rd failure | 4 seconds |
| 4th failure | → DLQ |

### Dead Letter Queue (DLQ)

After max retries, the message goes to the DLQ:

```typescript
channel.publish(EXCHANGE_DLX, options.queueName, msg.content, {
  persistent: true,
  headers: {
    'x-dead-letter-reason': (err as Error).message,
  },
});
channel.ack(msg);
```

DLQ messages sit in `{service}.events.dlq` until someone inspects or replays them manually via the RabbitMQ management UI.

---

## 9. How Each Service Uses RabbitMQ

### order-service

| Direction | Events |
|-----------|--------|
| **Publishes** | `OrderCreated`, `OrderConfirmed`, `OrderFailed` |
| **Consumes** | `InventoryReserved`, `InventoryRejected` |

Boot sequence in `rabbit.module.ts`:

```typescript
onModuleInit() {
  this.orders.getOutbox().startPublisher(getChannel);
  void startRetryDispatcher(this.channel, { retryQueueName: this.config.retry, ... });
  void startEventConsumer(this.channel, handlers, { queueName: this.config.main, ... });
}
```

### inventory-service

| Direction | Events |
|-----------|--------|
| **Publishes** | `InventoryReserved`, `InventoryRejected` |
| **Consumes** | `OrderCreated` |

Handler reserves stock inside a DB transaction and writes the response event to its own outbox:

```typescript
await client.query('BEGIN');
await client.query(`UPDATE inventory SET stock = stock - $1 WHERE id = $2`, [...]);
await this.outbox.insert(client, event);
await client.query('COMMIT');
```

### notification-service

| Direction | Events |
|-----------|--------|
| **Publishes** | *(none — terminal consumer)* |
| **Consumes** | `OrderConfirmed`, `OrderFailed` |

This service only consumes. It has no outbox publisher. It writes notification records to its DB and does not emit further events.

---

## 10. Observability and Debugging

### Metrics endpoint

Each service exposes `GET /metrics`. Example response shape from order-service:

```json
{
  "service": "order-service",
  "queues": {
    "main": 0,
    "retry": 0,
    "dlq": 0
  },
  "consumer": {
    "processed_events": 42,
    "failed_events": 1,
    "retries": 2,
    "dlq_count": 0,
    "idempotent_skips": 3,
    "average_processing_time_ms": 12.5
  },
  "outbox": {
    "unpublished_count": 0,
    "backlog": 0
  }
}
```

Queue depths are read via `channel.checkQueue()`.

### Structured logging

Every publish, consume, retry, and DLQ move is logged with `correlationId` and `eventId` — use these to trace a single order across services.

### RabbitMQ Management UI

http://localhost:15672 → **Queues** tab shows message counts, rates, and lets you inspect DLQ messages.

### Manual publish script

For experiments, `scripts/publish-event.js` publishes directly to the exchange (bypassing outbox):

```bash
node scripts/publish-event.js order.created '{"eventId":"...","eventType":"OrderCreated",...}'
```

---

## 11. Production Practices Used in This Project

These patterns mirror what you'd see in real production systems:

| Practice | Where | Why |
|----------|-------|-----|
| **Transactional outbox** | `outbox.service.ts` + DB schema | Atomicity between DB write and eventual publish |
| **Topic exchange with routing keys** | `rabbitmq-topology.ts` | Decoupled pub/sub; add consumers without changing producers |
| **Durable exchanges and queues** | `declareTopology` | Messages survive broker restart |
| **Persistent messages** | `persistent: true` on publish | Messages written to disk |
| **Consumer prefetch** | `channel.prefetch(10)` | Backpressure and fair dispatch |
| **Manual ACK** | `channel.ack(msg)` after success | Messages not lost on consumer crash mid-processing |
| **Idempotent consumers** | `processed_events` table | Safe under at-least-once delivery |
| **Retry with exponential backoff** | retry queue + dispatcher | Avoid hammering failing dependencies |
| **Dead letter queue** | `*.events.dlq` | Poison messages don't block the queue forever |
| **Correlation IDs** | Every `DomainEvent` | End-to-end tracing across services |
| **Startup connection retry** | `connectRabbit(30, 2000)` | Resilient to container startup ordering |
| **Graceful RabbitMQ outage** | Outbox skips publish, retries later | Orders still created when broker is down |
| **Healthchecks in Docker Compose** | `rabbitmq-diagnostics ping` | Services start only when broker is ready |
| **Consumer metrics** | `ConsumerMetrics` + `/metrics` | Visibility into throughput, failures, DLQ |
| **Saga state machine** | `saga_state` table in order-service | Orchestration without a central coordinator |
| **Idempotency keys on HTTP** | `Idempotency-Key` header on `POST /orders` | Safe client retries at the API layer |

---

## 12. Gaps: What Real Production Would Add

This is a learning lab. It implements the core patterns well, but intentionally omits or simplifies things you'd need at scale:

### Connection and channel management

| Gap | Current behavior | Production approach |
|-----|------------------|---------------------|
| **No automatic reconnect** | Connection nulled on `close`/`error`; no re-subscribe | Use a connection manager library or implement reconnect + re-declare topology + restart consumers |
| **Single shared channel** | One channel per service for publish + consume + retry | Separate publish and consume channels; recreate on error |
| **Topology declared by every service** | Race-safe but redundant | Dedicated init job or infrastructure-as-code (Terraform + RabbitMQ definitions) |

### Outbox pattern

| Gap | Current behavior | Production approach |
|-----|------------------|---------------------|
| **Polling (500ms)** | Simple `setInterval` | Change Data Capture (Debezium), LISTEN/NOTIFY, or transactional outbox relay libraries |
| **No publish confirmation** | Marks `published_at` after `channel.publish` returns | Use publisher confirms (`confirmSelect`) — only mark published after broker ACK |
| **At-most-once publish risk** | If process crashes after publish but before DB update, event could be published twice | Publisher confirms + idempotent consumers (partially covered) |
| **No outbox cleanup** | Rows stay forever | Archive or delete published rows after retention period |

### Messaging reliability

| Gap | Current behavior | Production approach |
|-----|------------------|---------------------|
| **No message TTL on retry queue** | Retry dispatcher handles backoff in app code | RabbitMQ `x-message-ttl` or delayed message plugin |
| **No circuit breaker** | Retries until DLQ | Stop retrying when downstream is clearly unhealthy |
| **No schema validation** | Trusts JSON shape | JSON Schema / Avro / Protobuf with schema registry |
| **No message versioning** | Single event shape | Version field + backward-compatible evolution |

### Operations and security

| Gap | Current behavior | Production approach |
|-----|------------------|---------------------|
| **guest/guest credentials** | Default RabbitMQ user | Per-service credentials with least privilege (write to exchange, read from own queue only) |
| **No TLS** | Plain AMQP | TLS for connections; often mTLS in Kubernetes |
| **No RabbitMQ clustering** | Single broker container | 3-node cluster for HA |
| **No federation/shovel** | N/A | Cross-region replication if needed |
| **DLQ has no alerting** | Manual inspection via UI | Alert when DLQ depth > 0; runbook for replay |
| **No distributed tracing** | Correlation ID in logs only | OpenTelemetry spans propagated via message headers |

### Scaling

| Gap | Current behavior | Production approach |
|-----|------------------|---------------------|
| **Single consumer instance** | One process per service | Horizontal scale: multiple instances consume from same queue (competing consumers) |
| **No priority queues** | FIFO | Priority for critical events if needed |
| **No rate limiting** | Unlimited publish rate | Rate limits on producers or per-queue |

### Testing

| Gap | Current behavior | Production approach |
|-----|------------------|---------------------|
| **No integration tests with Testcontainers** | Manual experiments via shell scripts | Automated CI tests spinning up RabbitMQ + Postgres |
| **Simulated failures via env var** | `SIMULATE_RANDOM_FAILURE=true` | Chaos engineering (Toxiproxy, Litmus) |

---

## 13. Hands-On Experiments

The project includes scripts to see RabbitMQ behavior under failure. Run the stack first:

```bash
docker compose up --build
```

### Experiment 1: RabbitMQ down (outbox resilience)

```bash
./scripts/experiments/02-rabbitmq-down.sh
```

What happens:
1. RabbitMQ is stopped.
2. You create an order — DB commit succeeds, outbox row stays unpublished.
3. Metrics show `outbox.unpublished_count > 0`.
4. Restart RabbitMQ — outbox publisher drains the backlog automatically.

### Experiment 2: Duplicate events (idempotency)

```bash
./scripts/experiments/03-duplicate-events.sh
```

Publishes the same `OrderCreated` event 3 times with the same `eventId`. Inventory metrics should show `idempotent_skips >= 2`.

### Experiment 3: Random failures (retries + DLQ)

```bash
./scripts/experiments/05-enable-random-failures.sh
```

Inventory consumer throws 30% of the time. Watch retries in logs and metrics:

```bash
curl -s http://localhost:3002/metrics | jq '.consumer'
```

### Experiment 4: Slow consumer (prefetch backpressure)

```bash
./scripts/experiments/04-slow-consumer.sh
```

Sets `ARTIFICIAL_CONSUMER_DELAY_MS` to simulate slow processing. Queue depth on `/metrics` grows while the consumer catches up.

---

## Quick Reference: File Map

| File | Responsibility |
|------|----------------|
| `shared/src/rabbitmq-connection.ts` | Connect, channel, prefetch, close |
| `shared/src/rabbitmq-topology.ts` | Exchanges, queues, bindings |
| `shared/src/events.ts` | Event types, routing keys, `DomainEvent` shape |
| `shared/src/outbox.service.ts` | Transactional outbox insert + publisher |
| `shared/src/event-consumer.ts` | Consume, retry dispatcher, idempotency |
| `shared/src/consumer-metrics.ts` | In-memory consumer counters |
| `services/*/src/rabbit.module.ts` | NestJS wiring per service |
| `docker-compose.yml` | RabbitMQ container + env vars |
| `.env.example` | Local dev RabbitMQ settings |
| `scripts/publish-event.js` | Manual event publish for experiments |

---

## Further Reading

- [docs/PHASE3_GUIDE.md](./PHASE3_GUIDE.md) — full walkthrough of Phase 3
- [docs/MICROSERVICES_ARCHITECTURE.md](./MICROSERVICES_ARCHITECTURE.md) — condensed architecture reference
- [RabbitMQ tutorials](https://www.rabbitmq.com/tutorials) — official beginner tutorials
- [Transactional Outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html) — Chris Richardson
