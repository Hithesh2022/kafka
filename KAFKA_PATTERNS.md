# Kafka Production Patterns — Problems, Solutions & Interview Guide

---

## Microservices Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         INFRASTRUCTURE (Docker)                             │
│  ZooKeeper:2181 │ Kafka:9092 │ Kafka-UI:8080 │ PostgreSQL:5432 │ Redis:6379 │
└─────────────────────────────────────────────────────────────────────────────┘

Client
  │ POST /api/orders
  ▼
┌──────────────────┐     outbox_events     ┌──────────────────┐
│  order-service   │──(same TX, PostgreSQL)─► OutboxPoller     │
│  :8081           │                        └──────┬───────────┘
│  - REST API      │                               │ publishes (Kafka tx)
│  - Order model   │◄──────────────────────────────┘
│  - Outbox table  │   saga reply consumer          orders.created
│  - SagaReplyConsumer                              │
└──────────────────┘                               ▼
         ▲                              ┌──────────────────────┐
         │ updates order status         │   payment-service    │
         │ (PAYMENT_COMPLETED, etc.)    │   :8082              │
         │                             │   - Consumer group:   │
         │ orders.payment.completed     │     payment-service   │
         │ orders.payment.failed        │   - Circuit Breaker   │
         │ orders.inventory.reserved    │   - Idempotency Guard │
         │ orders.inventory.failed      │   - Redis dedup       │
         │                             └──────────┬────────────┘
         │                                        │ orders.payment.completed
         │                                        ▼
         │                             ┌──────────────────────┐
         │                             │  inventory-service   │
         │                             │  :8083               │
         │                             │  - Consumer group:   │
         │                             │    inventory-service  │
         │                             │  - Circuit Breaker   │
         │                             │  - Idempotency Guard │
         │                             └──────────┬────────────┘
         │                                        │ orders.inventory.reserved
         │                                        │ orders.inventory.failed
         │                                        │ orders.notification
         └────────────────────────────────────────┤
                                                  ▼
                                       ┌──────────────────────┐
                                       │ notification-service  │
                                       │ :8084                 │
                                       │ - Consumer group:     │
                                       │   notification-service │
                                       │ - Email/SMS sender    │
                                       └──────────────────────┘

                          All services → orders.dlq
                                       ┌──────────────────────┐
                                       │    dlq-service        │
                                       │    :8085              │
                                       │ - DLQ inspector       │
                                       │ - Replay API          │
                                       │ - Alert integration   │
                                       └──────────────────────┘
```

### Why Microservices vs Monolith for Kafka?

| Concern | Monolith | Microservices |
|---------|----------|---------------|
| Deployment | Single JAR — redeploy entire app for any change | Deploy only the changed service |
| Scaling | Scale entire app even if only payment is slow | Scale payment-service independently |
| Failure isolation | Payment bug can crash order logic | payment-service crash doesn't affect inventory |
| Consumer groups | All in one group | Each service owns its group + offsets |
| Team ownership | Single codebase — merge conflicts | Each team owns their service |
| DB isolation | Shared schema risks | Each service owns its own DB (order_db, payment_db, inventory_db) |

### Service Port Map

| Service | App Port | Actuator Port | DB | Consumer Group |
|---------|----------|---------------|----|----------------|
| order-service | 8081 | 9091 | order_db | order-service |
| payment-service | 8082 | 9092 | payment_db | payment-service |
| inventory-service | 8083 | 9093 | inventory_db | inventory-service |
| notification-service | 8084 | 9094 | - | notification-service |
| dlq-service | 8085 | 9095 | dlq_db | dlq-service |
| Kafka UI | 8080 | - | - | - |

---

## Previous Monolith Architecture

```
REST Client
    │
    ▼
OrderController (POST /api/orders)
    │
    ▼
OrderService ──(@Transactional)──► orders table
                                 └─► outbox_events table (SAME TX)
                                          │
                                 OutboxPoller (every 5s)
                                          │
                ┌─────────────────────────┼──────────────────────────┐
                ▼                         ▼                          ▼
      orders.created             orders.payment.requested    orders.notification
           │                              │                          │
    OrderConsumer               PaymentConsumer           NotificationConsumer
    (order-processors)          (payment-processors)      (notification-service)
           │                              │
           ▼                             ▼
    SagaOrchestrator            CircuitBreaker ──► External Payment Gateway
           │
    orders.inventory.check
           │
    InventoryConsumer
           │
    orders.inventory.reserved / orders.inventory.failed
           │
    SagaOrchestrator (compensation if failed)
```

---

## Real-Time Problems Solved

---

### 1. DUAL-WRITE PROBLEM → Outbox Pattern

**Problem:**
```java
// WRONG — non-atomic, causes data inconsistency
orderRepository.save(order);           // ✅ DB write succeeds
kafkaTemplate.send("orders", event);   // ❌ Kafka publish CRASHES
// Result: order saved in DB, no event in Kafka — payment never triggered
```
Or the reverse:
```java
kafkaTemplate.send("orders", event);   // ✅ Kafka publish succeeds  
orderRepository.save(order);           // ❌ DB crashes
// Result: ghost event in Kafka, no order in DB
```

**Fix — Outbox Pattern (`OutboxService.java`, `OutboxPoller.java`):**
```
@Transactional
1. orders.save(order)           ← DB write
2. outbox_events.save(event)    ← Same DB transaction!
   ──── COMMIT ────
3. OutboxPoller reads outbox_events WHERE status='PENDING'
4. Publishes to Kafka
5. Marks row as PUBLISHED
```
**Guarantee:** If DB commits, the event WILL eventually reach Kafka.
If Kafka publish fails, the row stays PENDING and gets retried.
No ghost events. No lost events. **Atomic.**

**SQL query used:**
```sql
SELECT * FROM outbox_events WHERE status = 'PENDING'
ORDER BY created_at ASC LIMIT 100
FOR UPDATE SKIP LOCKED   -- prevents multiple instances from processing same row
```

---

### 2. DUPLICATE MESSAGES → Idempotency Guard

**Problem:**
Kafka guarantees **at-least-once** delivery. A message can be re-delivered when:
- Consumer crashes after processing but before committing offset
- Consumer group rebalance interrupts a consumer mid-processing
- Producer retries send (before idempotent producer was enabled)

**Fix — Redis-based Idempotency Guard (`IdempotencyGuard.java`):**
```java
// Atomic SET NX (set-if-not-exists)
Boolean isNew = redis.setIfAbsent("idempotency:" + eventId, "1", TTL_24H);
if (isNew == false) {
    // Already processed — skip, ACK offset, move on
    ack.acknowledge();
    return;
}
// First time — process the event
```
**Every event has a UUID `eventId`. Redis deduplication window = 24 hours.**
This makes all consumers effectively **exactly-once at the business logic level.**

---

### 3. LOST MESSAGES ON FAILURE → Manual ACK + `acks=all`

**Problem:**
Default `auto-commit` commits offset on a timer, independent of processing success.
If the consumer processes an event but crashes before committing, the offset advances
anyway → **message lost forever.**

**Fix — Manual ACK (`KafkaConsumerConfig.java`):**
```yaml
spring.kafka.listener.ack-mode: MANUAL_IMMEDIATE
spring.kafka.consumer.enable-auto-commit: false
```
```java
try {
    processEvent(event);
    ack.acknowledge();   // Commit offset ONLY after successful processing
} catch (Exception e) {
    // Do NOT ack → Kafka will redeliver → retried by error handler
    retryHandler.handleFailure(record, event, e);
    ack.acknowledge();   // ACK after routing to retry/DLQ (don't block partition)
}
```

**Producer side — `acks=all`:**
```yaml
spring.kafka.producer.acks: all          # Leader + ALL ISR replicas must confirm
enable.idempotence: true                 # Sequence numbers prevent broker-side duplicates
```

---

### 4. PARTITION BLOCKING (Poison Pill) → Dead Letter Queue (DLQ)

**Problem:**
A malformed message causes infinite retry loop:
```
[BAD MESSAGE] → consumer fails → Kafka redelivers → consumer fails → loop forever
All messages AFTER the bad one in that partition are stuck.
```

**Fix — DLQ + Exponential Backoff (`DlqHandler.java`, `KafkaConsumerConfig.java`):**
```java
// Spring DefaultErrorHandler with ExponentialBackOff
ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);  // 1s, 2s, 4s, 8s...
backOff.setMaxAttempts(3);
backOff.setMaxInterval(30_000L);

// After maxAttempts exceeded → DeadLetterPublishingRecoverer routes to orders.dlq
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
    (record, ex) -> new TopicPartition("orders.dlq", record.partition())
);
```
**Result:**
- Bad message → 3 retries with exponential backoff → routed to `orders.dlq`
- Partition unblocked → subsequent messages processed normally
- DLQ Consumer logs + alerts ops team for manual review & replay

---

### 5. TRANSIENT FAILURES → Retry Topic + Exponential Backoff

**Problem:**
Downstream service (payment gateway) has a 10-second outage.
Consumer fails, re-queued immediately, fails again immediately — wastes resources,
fills logs, hammers the broken service.

**Fix — Retry Topic with Backoff (`RetryHandler.java`):**
```
Attempt 1 fails → sleep 1s  → retry
Attempt 2 fails → sleep 2s  → retry
Attempt 3 fails → sleep 4s  → retry
Attempt 4 fails → send to orders.dlq
```
```java
// Manual retry routing in consumer
retryHandler.handleFailure(record, event, exception);

// RetryHandler increments header x-retry-count
// Routes to orders.retry (if count < max) or orders.dlq (if exhausted)
```
**Spring-managed:** `DefaultErrorHandler` + `ExponentialBackOff` handles this automatically
for most cases. `RetryHandler` provides manual control for business-logic-driven routing.

---

### 6. CASCADING FAILURES → Circuit Breaker

**Problem:**
Payment Service is down. Every consumer invocation hammers it, creates thread pile-up,
exhausts connection pool → **brings down the entire Order Service.**

**Fix — Resilience4j Circuit Breaker (`CircuitBreakerService.java`):**
```
State: CLOSED
  → failure rate < 50%: normal operation
  → failure rate ≥ 50% over last 10 calls: OPEN

State: OPEN
  → all calls fast-fail immediately (no network call)
  → fallback: return shouldRetry=true → consumer routes to retry topic
  → after 30s wait: HALF-OPEN

State: HALF-OPEN
  → allow 3 test calls
  → if pass → CLOSED
  → if fail → OPEN again
```
```java
@CircuitBreaker(name = "paymentService", fallbackMethod = "paymentFallback")
public PaymentResult processPayment(String orderId, BigDecimal amount) {
    return paymentGateway.charge(orderId, amount);
}

public PaymentResult paymentFallback(String orderId, BigDecimal amount, Exception ex) {
    return PaymentResult.builder().shouldRetry(true).build();
    // Consumer routes to retry topic instead of calling the broken service
}
```

---

### 7. DISTRIBUTED TRANSACTION — Saga Pattern

**Problem:**
Order creation spans Order Service → Payment Service → Inventory Service.
A 2-phase commit (2PC) is impractical — it blocks resources and is fragile under network partitions.

**Fix — Saga Choreography + Compensation (`OrderSagaOrchestrator.java`):**
```
ORDER_CREATED
    └─► PaymentConsumer: charge customer
        ├─► PAYMENT_COMPLETED
        │       └─► InventoryConsumer: reserve stock
        │           ├─► INVENTORY_RESERVED → ORDER_COMPLETED ✅
        │           └─► INVENTORY_FAILED   → Compensate: REFUND payment + CANCEL order
        └─► PAYMENT_FAILED → Compensate: CANCEL order
```
Each step is a local DB transaction. Failures trigger **compensating events** that undo previous steps.
No distributed locks. No 2PC. Services remain loosely coupled.

---

### 8. CONSUMER GROUP COORDINATION — Partition Assignment

**Problem:**
Multiple consumer instances in the same group — which one processes which partition?
How to scale without double-processing?

**Fix — Consumer Groups + Kafka's Partition Assignment:**
```
Topic: orders.created (3 partitions: P0, P1, P2)
Group: order-processors (3 instances)

Instance-1 → P0    (orderId hash % 3 == 0 go here)
Instance-2 → P1    (orderId hash % 3 == 1 go here)
Instance-3 → P2    (orderId hash % 3 == 2 go here)
```
**Key insight:** Partition key = `orderId`. All events for the SAME order always go to the
SAME partition → SAME consumer instance → ordering guaranteed per order.

**Multiple groups = independent consumers:**
```
orders.notification topic consumed by BOTH:
  - notification-service group (sends emails)
  - analytics-service group   (updates dashboards)
Each has its own offsets. Adding analytics group doesn't affect notification group.
```

---

### 9. REBALANCE STORM — Graceful Shutdown

**Problem:**
Rolling deployment causes rebalances. Each rebalance stops all consumers in the group temporarily,
spikes processing latency, and can trigger spurious duplicate processing.

**Fix — Cooperative Sticky Assignor + graceful shutdown:**
```yaml
# application.yml
spring.kafka.consumer.properties:
  partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```
- **Cooperative Sticky:** Only moves partitions that need to be moved (not all-stop-all-start)
- **Session timeout tuning:** `session.timeout.ms=30000`, `heartbeat.interval.ms=10000`
- On shutdown: Spring's `SmartLifecycle` stops consumers cleanly, waits for in-flight messages

---

### 10. EXACTLY-ONCE SEMANTICS — Transactional Producer

**Problem:**
Outbox Poller publishes a batch of events. App crashes after publishing 5/10.
On restart it re-reads all 10 PENDING events and publishes again → 5 duplicates in Kafka.

**Fix — Kafka Transactions (`KafkaProducerConfig.java`):**
```java
transactionalKafkaTemplate.executeInTransaction(ops -> {
    for (OutboxEvent event : pendingEvents) {
        ops.send(event.getTopic(), event.getAggregateId(), event.getPayload());
    }
    return null;
});
// All 10 messages committed atomically — or none are
```
Consumer side uses `isolation.level=read_committed` → only reads committed transaction messages.
```yaml
spring.kafka.consumer.properties:
  isolation.level: read_committed
```

---

## Key Kafka Configuration Explained

| Config | Value | Why |
|--------|-------|-----|
| `acks` | `all` | Strongest durability — leader + all ISR replicas must ACK |
| `enable.idempotence` | `true` | Producer PID + seq numbers → broker deduplicates retries |
| `enable-auto-commit` | `false` | Manual control — offset committed only after success |
| `isolation.level` | `read_committed` | Only see messages from committed transactions |
| `max.in.flight.requests` | `5` | Max value with idempotence enabled |
| `transactional.id` | `order-tx-` | Enables exactly-once producer transactions |
| `auto.offset.reset` | `earliest` | New consumer groups start from beginning |
| `session.timeout.ms` | `30000` | Max time before consumer considered dead |
| `max.poll.records` | `10` | Batch size per poll — tune based on processing time |

---

## Topic Design

| Topic | Partitions | Producers | Consumers | Purpose |
|-------|-----------|-----------|-----------|---------|
| `orders.created` | 3 | OrderService (via Outbox) | OrderConsumer | New orders |
| `orders.payment.requested` | 3 | OrderSaga | PaymentConsumer | Payment step |
| `orders.payment.completed` | 3 | PaymentConsumer | OrderSaga | Payment success |
| `orders.payment.failed` | 3 | PaymentConsumer | OrderSaga | Payment failure |
| `orders.inventory.check` | 3 | OrderSaga | InventoryConsumer | Inventory step |
| `orders.inventory.reserved` | 3 | InventoryConsumer | OrderSaga | Stock reserved |
| `orders.inventory.failed` | 3 | InventoryConsumer | OrderSaga | Stock unavailable |
| `orders.notification` | 3 | OrderSaga | NotificationConsumer | Customer comms |
| `orders.retry` | 3 | RetryHandler | OrderConsumer | Retry queue |
| `orders.dlq` | 3 | RetryHandler / Spring | DlqHandler | Failed messages |

**Partition key = `orderId`** — ensures all events for one order land in the same partition,
maintaining per-order processing order.

---

## Interview Questions & Answers

---

### Basic

**Q1: What is Kafka and how does it differ from traditional message queues (e.g., RabbitMQ)?**

| Kafka | RabbitMQ |
|-------|----------|
| Log-based — messages persisted on disk | Queue-based — messages deleted after consumption |
| Consumer controls its offset | Broker tracks delivery state |
| Messages replayed by multiple groups | Each message consumed once (by one consumer) |
| Pull-based polling | Push-based delivery |
| Designed for high-throughput streaming | Designed for routing/task queues |
| Retention-based cleanup | ACK-based deletion |

---

**Q2: Explain partitions, offsets, and consumer groups.**

- **Partition:** A topic is split into N ordered, immutable log files. Each partition is replicated across brokers.
- **Offset:** The sequential position of a message within a partition. Consumers commit offsets to track progress.
- **Consumer Group:** A set of consumer instances that collectively consume a topic. Kafka assigns each partition to exactly one consumer in the group.
  - Group A and Group B both consume Topic X independently with separate offsets.
  - Within Group A, each partition is owned by exactly one consumer.

---

**Q3: What is the difference between `acks=0`, `acks=1`, and `acks=all`?**

| acks | Behavior | Risk |
|------|----------|------|
| `0` | Fire and forget — no wait for ACK | Message lost if broker crashes |
| `1` | Leader ACKs immediately | Lost if leader crashes before replicating |
| `all` (-1) | All ISR replicas must ACK | Strongest durability, slightly higher latency |

Use `acks=all` + `min.insync.replicas=2` for production.

---

**Q4: What is the ISR (In-Sync Replicas) and why does it matter?**

ISR = the set of replicas that are fully caught up with the leader's log.
- `acks=all` only requires ACK from ISR members, not ALL replicas.
- `min.insync.replicas=2`: at least 2 replicas must be in ISR for a write to succeed.
- If ISR shrinks below `min.insync.replicas`, producer gets `NotEnoughReplicasException`.

---

### Intermediate

**Q5: How does Kafka achieve exactly-once semantics (EOS)?**

Three components working together:
1. **Idempotent Producer** (`enable.idempotence=true`): Each producer gets a PID + per-partition sequence number. Broker deduplicates using (PID, partition, seq) — safe to retry.
2. **Transactional Producer** (`transactional.id`): Wraps multiple sends in an atomic transaction. Either all messages commit, or none do.
3. **`isolation.level=read_committed`** on consumer: Consumer only reads messages from committed transactions, ignoring aborted transaction messages.

---

**Q6: What is the Outbox Pattern and why do we need it?**

The Outbox Pattern solves the dual-write problem:
- You cannot atomically write to a DB AND publish to Kafka.
- Solution: Write to an outbox table in the same DB transaction as the business entity.
- A separate poller reads the outbox and publishes to Kafka.
- Uses `FOR UPDATE SKIP LOCKED` to handle multiple poller instances safely.
- Guarantees at-least-once Kafka delivery with no lost or ghost events.

---

**Q7: What happens during a consumer group rebalance?**

When a consumer joins/leaves/crashes, Kafka triggers a rebalance:
1. Group coordinator sends `JoinGroup` request to all consumers.
2. All consumers **stop consuming** (stop-the-world for eager protocol).
3. Leader consumer is elected, computes partition assignment.
4. Assignments distributed — consumers resume.

**Problems:** Processing pause, potential duplicate processing (unacknowledged messages before rebalance).

**Fix:**
- `CooperativeStickyAssignor`: only moves the partitions that need to move (incremental rebalance).
- `session.timeout.ms` and `heartbeat.interval.ms` tuning to detect dead consumers faster.
- Idempotency guard prevents duplicates post-rebalance.

---

**Q8: How do you handle poison pill messages?**

A poison pill is a message that always causes consumer failure (malformed JSON, invalid data).
Without handling, it blocks the partition forever.

Solution:
1. Configure `DefaultErrorHandler` with `ExponentialBackOff` (retry N times with delay).
2. After N retries, `DeadLetterPublishingRecoverer` routes message to `topic.DLT` (DLQ).
3. DLQ consumer logs, alerts, and stores for human review.
4. Original topic partition is unblocked — next messages processed.
5. Ops team can replay from DLQ after fixing the root cause.

---

**Q9: What is the difference between at-least-once, at-most-once, and exactly-once?**

| Delivery | Guarantee | Risk |
|----------|-----------|------|
| **At-most-once** | No duplicates, but may lose messages | `acks=0`, auto-commit enabled |
| **At-least-once** | No message loss, but may duplicate | `acks=all`, manual commit, retries |
| **Exactly-once** | No loss, no duplicates | Idempotent producer + transactions + `read_committed` |

In practice: use **at-least-once + idempotent consumer** (Redis dedup). True EOS adds overhead and is often not worth the complexity unless financial transactions are involved.

---

**Q10: How does the Saga pattern work and what is the difference between Choreography and Orchestration?**

**Choreography (event-driven):**
- Each service listens for events and publishes its own result events.
- No central coordinator.
- Pros: decoupled, simple. Cons: hard to trace, distributed logic.

**Orchestration (command-driven):**
- A central saga orchestrator sends commands and reacts to replies.
- Pros: clear flow, easy to trace. Cons: central point of coupling.

**Compensation:**
When a step fails, the saga publishes compensation events to undo previous steps:
```
INVENTORY_FAILED → emit PAYMENT_REFUND_REQUESTED → emit ORDER_CANCELLED
```

---

### Advanced

**Q11: How do you handle consumer lag in production?**

Consumer lag = difference between latest offset (log end) and committed offset.
High lag = consumers falling behind producers.

Diagnosis:
```bash
kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group order-processors
```

Fixes:
1. **Increase consumer concurrency** (`setConcurrency(N)`) up to partition count.
2. **Increase partitions** → allows more consumer parallelism.
3. **Optimize processing** — reduce time per message (batch DB writes, async calls).
4. **Horizontal scaling** — add more consumer instances (up to partition count).
5. **Separate slow consumers** — use a separate consumer group with higher SLA.

Alert: Set Prometheus alert if lag > threshold for > 5 minutes.

---

**Q12: Explain Kafka's log compaction and when to use it.**

Log compaction retains only the LATEST message per key. Older messages with the same key are deleted.

Use cases:
- **User profile topic:** Keep only the latest profile per `userId`
- **Order status topic:** Keep only the latest status per `orderId`
- **Config topic:** Keep only the latest config per key

vs. **time-based retention:** Deletes all messages older than `retention.ms` regardless of key.

Configure:
```bash
kafka-topics.sh --create --topic user-profiles \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.5
```

---

**Q13: What is the `max.poll.interval.ms` setting and how does it relate to rebalances?**

`max.poll.interval.ms` (default 5 min): Maximum time between two consecutive `poll()` calls.
If a consumer doesn't call `poll()` within this window, Kafka considers it dead → triggers rebalance.

Common issue: slow message processing causes consumer to not call `poll()` for too long → unintended rebalance.

Fix:
- Reduce `max.poll.records` (fewer messages per poll → faster processing loop)
- Increase `max.poll.interval.ms` if processing is legitimately slow
- Offload heavy processing to async thread pool (but be careful with offset management)

---

**Q14: How does partition key selection affect performance and ordering?**

**Key = null:** Messages round-robin across partitions. Max throughput. No ordering guarantee.

**Key = orderId:** All events for one order → same partition → same consumer → ordering guaranteed per order.

**Hot partition problem:** If key distribution is skewed (e.g., one customer makes 90% of orders), one partition gets overloaded.

Fix:
- Use `orderId` (UUID) as key — even distribution.
- Avoid using `customerId` as key if customer order volume varies widely.
- Custom partitioner to handle skew: `implements Partitioner`.

---

**Q15: How would you implement a replay mechanism for the DLQ?**

```
Ops discovers issue in orders.dlq
    │
    ▼
Fix root cause (e.g., bug in PaymentConsumer)
    │
    ▼
DLQ Replay API:
  POST /api/dlq/replay?topic=orders.dlq&fromOffset=0&toOffset=500
    │
    ▼
DlqReplayService reads from orders.dlq
  → transforms/corrects message if needed
  → re-publishes to original topic (from x-original-topic header)
    │
    ▼
Normal consumer group processes replayed messages
  → Idempotency guard prevents double-processing if originally succeeded
```

Key considerations:
- Replay during off-peak hours to avoid overloading consumers.
- Use a separate consumer group for replay so it doesn't affect normal consumers.
- Monitor consumer lag during replay.

---

**Q16: How do you handle schema evolution in Kafka?**

**Without Schema Registry (this project):**
- Add new optional fields with default values in Jackson (`@JsonProperty(defaultValue)`)
- Never remove or rename fields in a breaking way
- Use semantic versioning in event type: `ORDER_CREATED_V2`
- Headers: `x-schema-version: 2`

**With Schema Registry (production recommendation):**
- Use Avro or Protobuf schemas
- Confluent Schema Registry enforces compatibility rules:
  - `BACKWARD`: new schema can read old messages
  - `FORWARD`: old schema can read new messages
  - `FULL`: both directions

```java
// Producer with Avro
props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://schema-registry:8081");
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
```

---

**Q17: What is `__consumer_offsets` topic?**

Kafka's internal topic where consumer group offsets are stored.
- Default: 50 partitions, replication factor 3.
- Consumer commits offsets here instead of to Zookeeper (since Kafka 0.9+).
- Compacted topic — retains latest offset per (group, topic, partition).
- Avoid manual modifications — use `kafka-consumer-groups.sh` to reset offsets.

---

**Q18: How does Kafka compare to a database for event storage?**

| | Kafka | Database |
|-|-------|----------|
| Purpose | Event streaming, real-time pipelines | Persistent state, CRUD |
| Storage | Append-only log, retention-based | Mutable rows, forever |
| Query | Sequential by offset | Random access, indexed |
| Consumers | Many independent consumers | Typically one application |
| Replay | Rewind offset | Rarely supported natively |
| Throughput | Millions msg/sec | Thousands of tx/sec |
| Use Kafka when | Events, audit log, stream processing | Current state of entities |

---

## Running the Project

```bash
# Start all infrastructure (Kafka, ZooKeeper, PostgreSQL, Redis, Kafka UI)
docker-compose up -d

# Wait for health checks, then start the Spring Boot app
./mvnw spring-boot:run

# Create an order (triggers the full saga)
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-001",
    "productId": "prod-abc",
    "quantity": 2,
    "totalAmount": 99.99
  }'

# View Kafka topics and messages
open http://localhost:8080  # Kafka UI

# Check metrics
curl http://localhost:9090/actuator/prometheus

# Check circuit breaker state
curl http://localhost:9090/actuator/circuitbreakers
```

## Message Flow Trace

```
POST /api/orders
  → OrderService.createOrder()
    → [TX START]
    →   orders.save() → order row in PostgreSQL
    →   outbox_events.save() → outbox row with payload
    → [TX COMMIT]

5 seconds later...
  → OutboxPoller.pollAndPublish()
    → SELECT * FROM outbox_events WHERE status='PENDING' FOR UPDATE SKIP LOCKED
    → kafkaTemplate.send("orders.created", orderId, eventPayload)
    → UPDATE outbox_events SET status='PUBLISHED'

  → OrderConsumer.consumeOrderCreated()
    → IdempotencyGuard.isDuplicate(eventId) → false (first time)
    → OrderSagaOrchestrator.onOrderCreated()
      → orderRepository.updateStatus(orderId, PAYMENT_REQUESTED)
      → kafkaTemplate.send("orders.payment.requested", orderId, paymentRequest)
    → ack.acknowledge() ← offset committed

  → PaymentConsumer.consumePaymentRequest()
    → CircuitBreakerService.processPayment()
      → [CIRCUIT CLOSED] → PaymentGateway.charge()
        → SUCCESS → PaymentResult(transactionId="TXN-abc123")
    → kafkaTemplate.send("orders.payment.completed", orderId, paymentEvent)
    → ack.acknowledge()

  → InventoryConsumer.consumeInventoryCheck()
    → CircuitBreakerService.checkAndReserveInventory()
      → stock=45, qty=2 → SUCCESS
    → kafkaTemplate.send("orders.inventory.reserved", orderId, inventoryEvent)
    → OrderSagaOrchestrator.onInventoryReserved()
      → orderRepository.updateStatus(orderId, COMPLETED)
      → kafkaTemplate.send("orders.notification", orderId, completionEvent)
    → ack.acknowledge()

  → NotificationConsumer.handleNotification()
    → "ORDER_COMPLETED" → sendOrderConfirmation()
    → ack.acknowledge()

Final state: Order status = COMPLETED ✅
```
