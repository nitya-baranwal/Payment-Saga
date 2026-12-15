# Explainer: Payments Saga, an order flow across microservices over Kafka

Read this once top to bottom. It assumes nothing and ends with the bugs the first real run found.

| If you have | Read |
|---|---|
| 5 minutes | §1, §2, §15 (measured results) |
| 45 minutes | §1–§13 |
| An hour | everything, especially §15 (measured numbers) and §19 (bugs found on the first real run), then run the demo in §18 |

> **Status (2026-12-05).** Built, run end to end and measured. `mvn verify` is green: 20 unit tests plus 10
> end-to-end tests on real MySQL + Kafka (Testcontainers). The whole stack runs from `docker compose --profile apps`,
> one order is traced across every service in Jaeger, and the load test passes all invariants with the bank failing
> and losing replies. The first real run found **eight bugs**: one in a stats endpoint, three in configuration,
> two in the test harness, one in tracing and one serious time-zone bug. They're all fixed, and §19 says how each
> was found. Every number in this doc was measured on a laptop with Docker Desktop (§15). Never quote a number you
> haven't measured.

---

## 1. What the app does, in plain English

You buy a PlayStation online. Behind the "Buy" button, three separate teams' systems must all agree:

| Service | Its job | Its own database |
|---|---|---|
| **order-service** | Takes the order, runs the whole process, tells you the result | `orders` |
| **inventory-service** | Holds a unit of stock for you | `inventory` |
| **payment-service** | Charges your card (via an external bank) and records the money in a ledger | `payments` |
| **bank-simulator** | Stands in for the outside card processor (like Stripe). It can be told to be slow, fail, or lose replies. | in memory |

**The hard part:** there's **no single database transaction** across three services. What if stock was reserved but
the card is declined? What if the payment service crashes halfway through? What if the bank charged the card but
the reply got lost? The app must always end in a consistent state:

- **Confirmed:** stock taken **and** money charged, exactly once.
- **Cancelled:** stock returned **and** money not taken (or refunded), exactly once.

Never "charged but no stock", never "charged twice", never "stock stuck forever".

The pattern that solves this is a **saga**: a sequence of local transactions, one per service. When a later step
fails, **compensating actions** undo the earlier ones.

---

## 2. The big idea in one picture

```
 client ── POST /api/orders (Idempotency-Key) ──► ORDER-SERVICE (orchestrator)
                                                     │ one DB tx: order row + idempotency key + ReserveStock in outbox
                                                     ▼
              Kafka  inventory.commands ──► INVENTORY-SERVICE ── StockReserved / StockRejected ──► inventory.events
                                                                                                        │
                                                     ┌──────────────────────────────────────────────────┘
                                                     ▼
                                            ORDER-SERVICE: reserved? -> AuthorizePayment
                                                     │
              Kafka  payment.commands   ──► PAYMENT-SERVICE ──HTTP──► BANK (retry + circuit breaker)
                                                     │   ledger journal (double-entry)
                                              PaymentAuthorized / PaymentDeclined ──► payment.events
                                                     │
                                                     ▼
                                    ORDER-SERVICE: authorized -> CONFIRMED
                                                   declined   -> ReleaseStock (compensation) -> CANCELLED
```

The one-sentence version:

> **The order service is the conductor. Every message is written to an outbox in the same transaction as the
> change. Every receiver ignores repeats. Every step that succeeded can be undone, and every undo is safe to run
> twice.**

---

## 3. Words you need (glossary)

| Word | Meaning here |
|---|---|
| **Microservice** | A small service that owns one job **and its own database**. Others may not read its tables; they send it messages. |
| **Database per service** | Here it's enforced by grants: the `orders` MySQL user can only touch the `orders` database (`deploy/mysql-init.sql`). |
| **Kafka** | A durable, replicated log of messages. Producers append, and consumers read at their own pace and remember their position (the *offset*). |
| **Topic / partition** | A topic is split into partitions (6 here). Messages with the **same key** always go to the same partition and are read **in order**. |
| **Key = orderId** | Every message of one order lands on one partition, so that order's steps are processed in sequence. |
| **Consumer group** | Services in one group share a topic's partitions. Each partition is read by one member at a time. |
| **Command / event** | A command asks for something (`ReserveStock`) and has one handler. An event says what happened (`StockReserved`). |
| **Saga** | A long business transaction made of local transactions plus compensations. |
| **Orchestration vs choreography** | *Orchestration*: one service (order-service) tells each step what to do. *Choreography*: each service reacts to others' events with no conductor. This project uses orchestration (§16). |
| **Compensation** | The business "undo" of a step that already committed: release stock, refund money. Not a rollback. |
| **Transactional outbox** | Write the outgoing message into your own database **in the same transaction** as the change; a relay sends it later. |
| **Inbox / idempotent consumer** | Record each message id you've processed, in the same transaction as its effect; skip repeats. |
| **Idempotency-Key** | A unique key the *client* sends with a request, so retrying the request never creates a second order. |
| **Double-entry ledger** | Accounting: every money movement is a journal of postings that **sum to zero**. Never update, only append. |
| **Retry** | Try a failed call again (with backoff). Only safe if the callee is idempotent. |
| **Circuit breaker** | After many failures, stop calling a broken dependency for a while and fail instantly instead. |
| **Timeout / deadline** | If a saga step gets no answer in time, assume nothing and compensate. |
| **Tombstone** | A row that says "this was cancelled before it happened", so a late request is refused. |
| **DLT** | Dead-letter topic: where unreadable messages go so they don't block the others. |
| **Trace** | One request's path across all services, with timings (Jaeger UI, `localhost:16686`). |

---

## 4. Code map

```
payments-saga/
├── common/                      shared library, used by every service
│   ├── contracts/Topics.java        topic names, Kafka header names
│   ├── contracts/Messages.java      every command and event (Java records)
│   ├── messaging/OutboxWriter       append a message in the current DB tx (+ trace context)
│   ├── messaging/OutboxRelay        outbox -> Kafka, oldest first, one relay per service
│   ├── messaging/Inbox              "have I processed this message id?" in the current tx
│   ├── messaging/Incoming           parse a Kafka record (id, type, JSON); bad ones are PoisonMessage
│   ├── messaging/KafkaErrorHandling transient -> retry in place forever; poison -> <topic>.DLT
│   ├── messaging/KafkaTopicsConfig  declares the topics (6 partitions) + DLTs
│   └── resources/common-schema.sql  outbox + inbox tables, saga-defaults.yml shared config
├── order-service/   :8081   OrderController, OrderService (idempotency keys), SagaOrchestrator (state machine),
│                            ReplyListener, TimeoutSweeper, OrderRepository (compare-and-set)
├── inventory-service/ :8082 StockService (reserve/release), InventoryCommandListener, InventoryController
├── payment-service/ :8083   PaymentService, BankClient (Resilience4j), Ledger (double-entry), PaymentController
├── bank-simulator/  :8084   fake card processor with chaos knobs
├── e2e-tests/               SagaE2EIT: all four services in one JVM on real MySQL + Kafka (Testcontainers), 10 tests
├── scripts/load.py          load + chaos test: fires N orders, waits for every saga, checks every invariant
├── deploy/mysql-init.sql    three databases, three users, one grant each
├── Dockerfile               one multi-stage file for all four services (--build-arg SERVICE=…), JRE-only, non-root
├── .github/workflows/ci.yml mvn verify (unit + e2e), then one image per service, pushed to GHCR on main
└── docker-compose.yml       MySQL 8.4, Kafka 3.9 (KRaft, no ZooKeeper), Jaeger; profile "apps" runs the services too
```

Unit tests: `SagaOrchestratorTest` (state machine, stale replies, timeouts), `RequestHashTest` (idempotency-key
hashing), `LedgerTest` (balanced journals), `IncomingTest` (poison-message parsing). The order service also serves a
console at `http://localhost:8081/` for placing orders and breaking the bank. Each order is drawn as its route
(stock → payment → confirmed) with any compensation shown as a red path back, and five correctness checks are
recomputed live. `?open=<orderId>` opens an order's saga timeline from a link.

Each service has its own config file name (`order-service.yml`, …) and schema file (`order-schema.sql`, …), so all
four can run inside one JVM for the end-to-end test without their files colliding.

---

## 5. Walkthrough 1: placing an order (happy path), step by step

### Step 1: The client sends the order

```http
POST /api/orders
Idempotency-Key: 6f1c...-checkout-42
{"customerId": "priya", "items": [{"sku": "PS5", "qty": 1}]}
```

`OrderController` validates the input: customer id format, 1–10 items, quantity 1–5, known SKUs.
`OrderService.create` computes the price from order-service's **own price table** (`prices`); it never trusts a
price sent by the client.

### Step 2: One transaction in the orders database

```sql
BEGIN;
  INSERT INTO idempotency_keys(idem_key, request_hash, order_id) ...;   -- see §9
  INSERT INTO orders(id, ..., status='STOCK_PENDING', deadline_at=now+10s);
  INSERT INTO order_steps(...'order created');                           -- timeline for the UI
  INSERT INTO outbox(topic='inventory.commands', msg_key=orderId, type='ReserveStock', payload=...);
COMMIT;
```

The API answers **`202 Accepted`** right away with the order (status `STOCK_PENDING`). The rest happens
asynchronously; the client polls `GET /api/orders/{id}`.

### Step 3: The outbox relay sends `ReserveStock` to Kafka

`OutboxRelay`, every 50 ms (§8.1), sends it to `inventory.commands`, key = orderId.

### Step 4: Inventory reserves the stock

`InventoryCommandListener` runs one transaction in the inventory database:

```sql
BEGIN;
  INSERT IGNORE INTO inbox(consumer, message_id) ...;          -- seen before? then stop here
  SELECT available FROM products WHERE sku='PS5' FOR UPDATE;   -- lock rows in sorted SKU order (no deadlocks)
  -- enough of every item?  yes:
  UPDATE products SET available = available - 1, allocated = allocated + 1 WHERE sku='PS5';
  INSERT INTO reservations(order_id, items, status='RESERVED');
  INSERT INTO outbox(topic='inventory.events', type='StockReserved');
COMMIT;
```

The invariant per product is **`available + allocated = total`**. `GET /api/inventory/check` verifies it.

### Step 5: The orchestrator moves on

`ReplyListener` receives `StockReserved` and, in one transaction (inbox + state change + next command),
`SagaOrchestrator` does:

```sql
UPDATE orders SET status='PAYMENT_PENDING', deadline_at=now+15s
 WHERE id=? AND status='STOCK_PENDING';        -- compare-and-set: only from the expected state
INSERT INTO outbox(topic='payment.commands', type='AuthorizePayment', payload={orderId, customerId, amountCents});
```

### Step 6: Payment charges the card (§10, §11)

1. The **bank is called outside any DB transaction**, through retry + circuit breaker, with idempotency key
   `paymentId = UUID derived from orderId`.
2. The bank approves. One transaction then writes:
   - the `payments` row (`AUTHORIZED`);
   - the ledger journal (Dr bank_clearing, Dr fees, Cr revenue);
   - the inbox row;
   - `PaymentAuthorized` in the outbox.

### Step 7: Confirmed

The orchestrator does `PAYMENT_PENDING → CONFIRMED` and publishes `OrderConfirmed` on `order.events` for anyone else
(email, shipping, analytics). The client's next poll shows `CONFIRMED` with the full step timeline.

---

## 6. Walkthrough 2: when things go wrong (compensation)

The state machine (`OrderStatus.java`):

```
                 StockReserved              PaymentAuthorized
 STOCK_PENDING ───────────────► PAYMENT_PENDING ───────────────► CONFIRMED
      │                               │                              │
      │ StockRejected                 │ PaymentDeclined              │ customer cancels
      ▼                               ▼                              ▼
  CANCELLED                     RELEASING_STOCK ◄──PaymentRefunded── REFUNDING
                                      │                              ▲
                                      │ StockReleased                │ payment step timed out
                                      ▼                              │ (from PAYMENT_PENDING)
                                  CANCELLED
  STOCK_PENDING ──timed out──► RELEASING_STOCK ──StockReleased──► CANCELLED
```

| What happened | What the orchestrator does | Why |
|---|---|---|
| **Out of stock** (`StockRejected`) | → `CANCELLED` | Nothing succeeded, so nothing to undo |
| **Card declined** (`PaymentDeclined`) | → `RELEASING_STOCK`, send `ReleaseStock` → on `StockReleased` → `CANCELLED` | Undo the step that succeeded (stock), in reverse order |
| **Customer cancels a confirmed order** | → `REFUNDING`, send `RefundPayment` → `RELEASING_STOCK` → `CANCELLED` | Undo both steps, newest first |
| **Stock step timed out** (no reply in 10 s) | → `RELEASING_STOCK`, send `ReleaseStock` | We don't know if the reserve happened, so undo it either way (§7) |
| **Payment step timed out** (no reply in 15 s) | → `REFUNDING`, send `RefundPayment`, then release stock | We don't know if the card was charged, so refund either way |

**Compensation is a business action, not a rollback.** The reservation row stays, with status `RELEASED`; the
ledger gets a **new** reversing journal (§10). History is never erased, which matters for audits.

**Stale replies are ignored safely.** Every transition is a compare-and-set
(`UPDATE … WHERE id=? AND status=<expected>`). If a `PaymentAuthorized` arrives after the order already timed out
into `REFUNDING`, the update matches zero rows. The orchestrator records an `IGNORED` step on the timeline and does
nothing, and the refund already in flight takes care of the money.

---

## 7. Timeouts: the hardest part of any saga

If payment-service is down, the `AuthorizePayment` command just waits in Kafka. Without a deadline the order would
be stuck in `PAYMENT_PENDING` forever.

`TimeoutSweeper` runs every second. It finds orders past `deadline_at` in a waiting state and calls
`SagaOrchestrator.timeout`.

**The key insight: a timeout means "unknown", not "failed".** The authorize might still run later, because the
command is still in Kafka. So on a timeout the orchestrator compensates **everything that might have happened**.
Two properties make that safe:

1. **Per-order ordering.** `RefundPayment` has the same key (orderId) as `AuthorizePayment`, so it's on the same
   partition, **after** it. Payment-service always processes the authorize first and the refund second.
2. **Compensations accept "nothing to undo".**
   - A refund for an order with no payment writes a **`VOIDED` tombstone** row. If an authorize for that order ever
     shows up later, the unique `order_id` key rejects it, and the service answers `PaymentDeclined(VOIDED)`. If the
     bank had already approved it, the service also calls the bank to refund (`PaymentService.authorize`).
   - A release of stock that was never reserved writes a **`RELEASED` tombstone**. A late `ReserveStock` is then
     answered `StockRejected(ALREADY_RELEASED)` instead of locking stock forever.

The timeouts are configurable: `saga.timeouts.stock` = 10 s, `saga.timeouts.payment` = 15 s. The payment budget
must exceed the worst case of the bank client (3 attempts × 1 s read timeout + backoff ≈ 3.3 s).

---

## 8. Messaging guarantees: outbox, Kafka, inbox

### 8.1 Outbox: never lose a message, never send a phantom

The trap is **dual writes**: "save to DB, then send to Kafka" are two systems, so a crash in between breaks one of
them:

| Order | Crash in between causes |
|---|---|
| DB commit, then Kafka send | The change happened, but **nobody is told**: the saga is stuck |
| Kafka send, then DB commit | Others act on a change that **then rolled back**: a phantom |

The **outbox** removes the second system from the transaction. The message is a row in the same database, in the
same commit (`OutboxWriter.append`, marked `@Transactional(MANDATORY)` so it can't be called outside one).

`OutboxRelay` then does, every 50 ms:

```
BEGIN
  SELECT GET_LOCK('outbox-relay-<service>', 0)     only one relay per service, even with several replicas
  SELECT … FROM outbox WHERE published_at IS NULL ORDER BY seq LIMIT 200 FOR UPDATE SKIP LOCKED
  send each to Kafka; wait for every ack (acks=all, idempotent producer)
  UPDATE outbox SET published_at = now
COMMIT; RELEASE_LOCK
```

If the app crashes after Kafka acked but before COMMIT, the rows are sent again: **at-least-once**. Hence the inbox.

**Why one relay per service:** with two relays running at once, an order's `AuthorizePayment` and a later
`RefundPayment` could be sent by different relays and reach Kafka in the wrong order. The `GET_LOCK` plus
`ORDER BY seq` keeps them in order.

### 8.2 Kafka settings that matter

| Setting | Value | Why |
|---|---|---|
| Message key | orderId | One order's messages share a partition, so they're processed in order |
| Partitions | 6 per topic | Up to 6 consumers per group in parallel; different orders run concurrently |
| Producer | `acks=all`, `enable.idempotence=true` | No loss on broker failover; no duplicates from producer retries |
| Consumer | `enable-auto-commit=false` | The offset is committed only after the handler's DB transaction committed |
| Listener concurrency | 6 threads per service (= partitions) | One thread per partition, order kept within each. It was 3, which left half the parallelism unused and caused stock timeouts under load (§19.2) |
| Topics | declared by the services; broker auto-create off | No accidental topics from typos |

### 8.3 Inbox: process each message's effect exactly once

Kafka can deliver the same message twice: the consumer crashes after committing to the DB but before committing the
offset, or the relay re-sends. Every handler therefore does, **in the same transaction as its effect**:

```sql
INSERT IGNORE INTO inbox(consumer, message_id) VALUES ('inventory-service', ?);  -- 0 rows -> a repeat: do nothing
```

The dedupe record and the effect commit together. Either both happened, so the repeat is skipped, or neither did,
so the repeat is the first real time. That's **at-least-once delivery + idempotent consumer = exactly-once
effect**.

There's also a second, business-level layer:
- inventory keeps one `reservations` row per order;
- payment keeps one `payments` row per order (primary key `order_id`);
- the ledger allows one journal per `(order_id, kind)`.

So even a *different* message asking for the same thing twice can't double-reserve, double-charge or double-post.

### 8.4 When a message can't be processed

`KafkaErrorHandling` separates two kinds of failure:

| Kind | Example | Handling |
|---|---|---|
| **Transient** | MySQL down, deadlock, bank down during a refund | Retry **the same record, in place**: 200 ms, 400 ms … up to 5 s between tries, **forever**. The partition waits, so order is never broken. |
| **Poison** | Bad JSON, unknown message type, missing headers (`PoisonMessage`) | **No retry.** Published to `<topic>.DLT` with the error in the headers; the partition moves on. |

**The trade-off:** a transient error on one order blocks the other orders on the same partition until it clears.
That's the price of per-order ordering. The alternative, Spring Kafka's non-blocking retry topics, would let later
messages overtake earlier ones (a `RefundPayment` before its `AuthorizePayment`). The tombstones would survive that
too, but blocking retry is the simpler guarantee.

---

## 9. Idempotency keys: retrying "Buy" never buys twice

The client's request can time out even though the server created the order. The client retries. Without
protection, that's **two orders and two charges**: the classic payments bug.

The client sends `Idempotency-Key` (required; the API answers 400 without it). Like Stripe:

| Case | Result |
|---|---|
| First request with key K | Order created, **202**, `Idempotent-Replayed: false` |
| Retry with K, **same** body | **The same order** is returned, **200**, `Idempotent-Replayed: true`. Nothing new is created. |
| K reused with a **different** body | **422 `IdempotencyKeyReused`**. That's a client bug: don't guess. |
| Two identical requests **at the same moment** | Both insert K; the second blocks on the primary-key lock until the first commits, then gets "duplicate" and returns the first's order |

"Same body" means a SHA-256 of a canonical form (customer + items sorted), so `[PS5, XBOX]` and `[XBOX, PS5]` count
as the same request. The key, the order and the first outbox message are **one transaction**, so there's no
half-created state and no "in progress" status is needed.

---

## 10. The double-entry ledger

Money must be auditable, so balances are **never updated in place**. Every movement is a **journal** whose
**postings sum to zero** (debits positive, credits negative). A refund is a **new reversing journal**, not a delete.

```
CHARGE  ₹1,000.00   Dr bank_clearing      971.00   the bank owes us this
                    Dr processing_fees     29.00   2.9 % kept by the processor
                    Cr merchant_revenue -1,000.00
REFUND  ₹1,000.00   Dr merchant_revenue  1,000.00
                    Cr bank_clearing    -1,000.00  fees are not returned (as with real processors)
```

Tables (`payment-schema.sql`):
- `ledger_journals(id, order_id, kind)` with **UNIQUE (order_id, kind)**: charged at most once, refunded at most
  once, whatever the messaging does;
- `ledger_postings(journal_id, account, amount_cents)`;
- balance = `SUM(amount_cents) GROUP BY account`.

`Ledger.post` refuses an unbalanced journal before writing anything. `GET /api/ledger/check` verifies the
invariants and returns `ok: true/false`:

| Check | Must be |
|---|---|
| Sum of **all** postings | 0 |
| Journals whose postings don't sum to 0 | 0 |
| Orders with two journals of the same kind | 0 |
| Revenue balance | equal to the sum of currently `AUTHORIZED` payments (refunded ones net to 0) |

---

## 11. Talking to an unreliable bank: timeouts, retry, circuit breaker

`BankClient` calls the external bank over HTTP, wrapped in Resilience4j (config in `payment-service.yml`):

| Layer | Setting | Purpose |
|---|---|---|
| **Timeouts** | 500 ms connect, 1 s read | A slow bank must not hold our threads |
| **Retry** | 3 attempts, 100 ms then 200 ms backoff, only on `BankUnavailable` (timeout, refused, 5xx) | Ride out blips |
| **Circuit breaker** | Opens when ≥ 50 % of the last 100 calls failed (after at least 50). Stays open 5 s, then lets 3 trial calls through. | Stop hammering a dead dependency; fail in microseconds instead of seconds. The window was 20 calls, which tripped on random noise and threw away 25 % of orders (§19.3) |

**Retries are only safe because the bank is idempotent.** The `paymentId` sent to the bank is derived from the
orderId (`UUID.nameUUIDFromBytes("payment:"+orderId)`). So every retry, Kafka redelivery or duplicate reaches the
bank with the **same key**, and the bank returns its first answer instead of charging again. The simulator's
`lostReplyRate` chaos knob exists to demonstrate exactly this: the bank charges, then the reply is "lost", and our
retry is answered from the bank's memory.

**A decline is an answer, not an error.** "Insufficient funds" returns normally and never trips the breaker.

**Authorize fails fast; refund never gives up:**

| | If the bank is unavailable after retries, or the circuit is open |
|---|---|
| **Authorize** | Answer `PaymentDeclined(PSP_UNAVAILABLE / CIRCUIT_OPEN)`. The saga releases the stock and the order is cancelled. The customer can try again; nobody is charged. |
| **Refund** | **Throw.** Kafka retries the same message with backoff until the bank answers. Money we owe back must be returned. |

**The bank is never called inside a database transaction.** The flow is: call the bank, *then* open a transaction
for result + ledger + inbox + reply. A 1-second bank call inside a transaction would hold a DB connection and its
row locks for a second.

**The rare race this creates.** The order times out while we're waiting on the bank, so a `RefundPayment` writes the
`VOIDED` tombstone first. Our insert then hits the duplicate key, we answer `PaymentDeclined(VOIDED)`, and if the
bank had approved, we immediately ask the bank to refund. It's counted in `/api/payments/stats` as
`voidedWhileAtBank`.

---

## 12. Distributed tracing (one trace per order across all services)

Micrometer Tracing (OpenTelemetry bridge) exports spans to Jaeger (`http://localhost:16686`).

- **HTTP spans:** automatic.
- **Kafka spans:** `observation-enabled: true` on the KafkaTemplate and the listeners. Producers add a
  `traceparent` header; consumers continue that trace.
- **The gap, and the fix:** the outbox breaks the chain. The relay sends the message later, on another thread,
  outside the original request's trace. So `OutboxWriter` stores the current W3C `traceparent` in the outbox row.
  `OutboxRelay` then starts a span with that stored context as its parent before sending, and the Kafka producer
  span becomes its child.

- **The bank call:** `BankClient` uses Spring Boot's auto-configured `RestClient.Builder`, which carries the
  observation registry. So the call gets a client span and sends a `traceparent` header. (The first version built its
  own `RestClient.builder()` and the bank call was invisible: §19.7.)
- **No noise:** `management.observations.enable.tasks.scheduled: false`. Otherwise every 50 ms relay tick becomes its
  own empty trace (§19.7).

**Verified in Jaeger.** One order produces exactly one trace with 16 spans across three services:

```
  +0 ms    order-service      http post /api/orders                18 ms
  +112 ms  order-service      outbox relay ReserveStock  -> inventory.commands send
  +117 ms  inventory-service  inventory.commands receive           45 ms
  +212 ms  inventory-service  outbox relay StockReserved -> inventory.events send
  +217 ms  order-service      inventory.events receive              9 ms
  +236 ms  order-service      outbox relay AuthorizePayment -> payment.commands send
  +242 ms  payment-service    payment.commands receive             62 ms
  +245 ms  payment-service      http post  (the bank)              36 ms
  +343 ms  payment-service    outbox relay PaymentAuthorized -> payment.events send
  +371 ms  order-service      payment.events receive               12 ms
  +418 ms  order-service      outbox relay OrderConfirmed -> order.events send
```

About 0.4 s from click to `CONFIRMED` on an idle system. Most of the gaps are the relay's 50 ms polling, paid on
each of 4 hops. That's the cost of a polling outbox, and the main argument for CDC (§16). The bank simulator itself
isn't in Jaeger: it stands in for an external company, which wouldn't send its spans to us, so the client span is the
right place to see it.

Logs carry the `traceId` too (Spring Boot's default correlation pattern), so you can grep one order across all four
services' logs.

---

## 13. Data model

**orders** database (order-service):

| Table | Holds |
|---|---|
| `orders` | id, customer, items (JSON), amount, **status**, cancel reason, **deadline_at**, timestamps |
| `order_steps` | the saga timeline: every transition, every message sent, every ignored stale reply |
| `idempotency_keys` | key → request hash, order id |
| `prices` | price snapshot per SKU |
| `outbox`, `inbox` | shared messaging tables (`common-schema.sql`) |

**inventory** database:

| Table | Holds |
|---|---|
| `products` | sku, total, available, allocated (CHECK ≥ 0). Invariant: `available + allocated = total` |
| `reservations` | one row per order: `RESERVED` / `REJECTED` / `RELEASED` (also tombstones) |

**payments** database:

| Table | Holds |
|---|---|
| `payments` | one row per order: `AUTHORIZED` / `DECLINED` / `REFUNDED` / `VOIDED`, bank ref, idempotency key `payment_id` |
| `ledger_journals`, `ledger_postings` | the double-entry ledger |

**Kafka topics** (6 partitions each, key = orderId), each with a `.DLT`:

| Topic | Messages | Producer → consumer |
|---|---|---|
| `inventory.commands` | ReserveStock, ReleaseStock | order → inventory |
| `inventory.events` | StockReserved, StockRejected, StockReleased | inventory → order |
| `payment.commands` | AuthorizePayment, RefundPayment | order → payment |
| `payment.events` | PaymentAuthorized, PaymentDeclined, PaymentRefunded | payment → order |
| `order.events` | OrderConfirmed, OrderCancelled | order → anyone |

Each record carries the headers `messageId` (dedupe), `type` (which record class) and `traceparent`. The value is
the record as JSON.

---

## 14. Failure handling: what happens when…

| Failure | What happens | Ends as |
|---|---|---|
| Client retries POST (timeout, double click) | Same Idempotency-Key → same order returned | One order, one charge |
| Out of stock | `StockRejected` → CANCELLED | Nothing charged |
| Card declined | Stock released (compensation) → CANCELLED | Stock back, nothing charged |
| Bank down / slow | Retries, then fail fast; the circuit opens after repeated failures; saga compensates | CANCELLED (`PSP_UNAVAILABLE` / `CIRCUIT_OPEN`), nothing charged |
| Bank charged but the reply was lost | Retry with the same paymentId gets the original answer | Charged once |
| **inventory- or payment-service down** | Commands wait in Kafka. If the service is back before the deadline, the saga continues; otherwise the timeout compensates. | CONFIRMED or CANCELLED: never stuck |
| order-service down | Replies wait in Kafka; on restart it continues (and the sweeper handles deadlines that passed meanwhile) | Completes |
| Kafka down | Outbox rows pile up (orders still accepted, 202); the relay retries every 50 ms and drains when Kafka is back | Delayed, not lost |
| MySQL down for one service | Its listener retries the same record with backoff; its partition waits | Delayed, ordered |
| Crash after the DB commit, before the Kafka offset commit | Redelivery, skipped by the inbox | Applied once |
| Relay crash after send, before marking sent | Re-sent, skipped by the inbox | Applied once |
| Unreadable message | Goes to `<topic>.DLT`, partition continues | Needs a human; alert on DLT > 0 |
| Late reply after a timeout | Compare-and-set fails; recorded as IGNORED; tombstones refuse late work | Consistent |
| Refund while the bank is down | Retried until it succeeds | Refunded eventually |
| Two orders lock the same products | Rows are always locked in sorted SKU order | No deadlock |

**Tests that prove these** (`SagaE2EIT`, all four services on real MySQL 8.4 + Kafka 3.9 via Testcontainers,
about 35 s). The invariants are checked after **every** test:

| Test | Proves |
|---|---|
| `happyPathConfirmsAndChargesOnce` | the basic flow, one journal |
| `idempotencyKeyMakesRetriesSafe` | replay → same order; same key, different body → 422 |
| `declinedCardReleasesTheStock` | compensation |
| `outOfStockCancelsWithoutCharging` | first step fails → nothing to undo |
| `customerCancelRefundsAndRestocks` | two compensations, newest first |
| `lostBankRepliesNeverChargeTwiceOrSilently` | idempotent retries against the bank |
| `bankOutageOpensTheCircuitAndChargesNobody` | breaker opens, then recovers after half-open |
| `paymentServiceDownMidSagaTimesOutCompensatesAndRecovers` | a service dies mid-saga: timeout, compensation, restart |
| `poisonMessageGoesToTheDeadLetterTopicAndTrafficContinues` | DLT, and the partition isn't blocked |
| `concurrentMixedTrafficEndsConsistent` | concurrency |

The e2e suite deliberately runs in the `Asia/Kolkata` time zone (`-Duser.timezone` in the root `pom.xml`). CI runs in
UTC, which hides time-zone bugs, and we had one (§19.8).

---

## 15. The invariants (the whole system's definition of "correct")

After any run, however much chaos:

1. **Every order is terminal** (CONFIRMED or CANCELLED) once no traffic is in flight. None stuck.
2. **Inventory:** for every product, `available + allocated = total`. Allocated units = units in CONFIRMED orders.
3. **Ledger:** `/api/ledger/check` gives `ok: true`: all postings sum to 0, no unbalanced or duplicate journals, and
   revenue = authorized amounts.
4. **Payments vs orders:** `AUTHORIZED` payments = CONFIRMED orders, one to one, with the same amounts.
5. **Bank vs us:** the bank's approved-and-not-refunded total (`/api/bank/stats`) = our revenue. Nothing charged
   that we don't know about.

`scripts/load.py` fires N orders, waits until every saga is terminal, then checks the invariants. Two details
matter:
- It compares the bank with our ledger **for this run only** (a snapshot before, a delta after), because the bank
  simulator's memory resets on restart while MySQL doesn't.
- It **polls** until the two agree, and reports how long that took. Voids for "outcome unknown" payments are retried
  until the bank accepts them, so the books converge **eventually**, not instantly (§19.4).

### Measured results

The setup: a MacBook (10 cores), everything in Docker Desktop (`docker compose --profile apps`), MySQL with full
durability (redo log and binlog fsynced on every commit). The load used 2,000 orders, 20 % of them from
"broke" customers who get declined, and 4 SKUs.

| Scenario | Accepted (POST) | Sagas finished | Saga time p50 / p99 | Outcome | Invariants |
|---|---|---|---|---|---|
| Idle, one order (Jaeger trace) | 18 ms | n/a | ≈ 0.4 s | CONFIRMED | ✓ |
| 8 concurrent clients | 568 req/s, p99 35 ms | **308/s** | 1.3 s / 2.3 s | 800 confirmed, 200 declined | all ✓ |
| 100 concurrent clients (burst) | 462 req/s, p99 0.7 s | 176/s | 7.0 s / 10.2 s | 1,600 / 400 | all ✓ |
| Bank: 10 % failures + 10 % lost replies | 707 req/s | 137/s | 6.2 s / 11.2 s | 1,591 confirmed; 10 `PSP_UNAVAILABLE`; **0** `CIRCUIT_OPEN` | all ✓, books matched at once |
| Bank: 30 % failures + 20 % lost replies | 954 req/s | 128/s | 12.8 s / 13.9 s | 664 confirmed; 1,088 `CIRCUIT_OPEN`; 82 `PSP_UNAVAILABLE` | all ✓, books matched 4.2 s after the last saga |

Across the chaos runs the bank "lost" **365 replies** after charging, and saw **301 repeat calls** with the same
payment id. There were **zero double charges**, and the bank's books matched our ledger to the cent every time.

**How to read the latency numbers.** Accepting an order is cheap: one transaction, then 202. Finishing the saga is
bounded by how fast the consumers drain Kafka: about 300 sagas/s here. A burst of 460 orders/s therefore queues, and
saga time is mostly **time spent waiting in the queue**, not work. With fewer concurrent clients, p50 drops to 1.3 s.
Why the drain rate is only ~300/s:
1. **fsync per commit.** Every message is its own transaction, and Docker Desktop's disk makes each fsync expensive.
   Relaxing durability as an experiment (`innodb_flush_log_at_trx_commit=2`, `sync_binlog=0`) raised throughput
   153 → 241 sagas/s and halved p50. It stayed off: you don't buy speed with durability in a payments system.
2. **Hot rows.** All orders hit 4 SKU rows. Each `SELECT … FOR UPDATE` lock is held until commit, so orders for the
   same product queue on that row. That's what a flash sale looks like.
3. **One transaction per message.** Batching (handle a poll's worth of records in one transaction) is the next
   lever.

---

## 16. Design decisions and alternatives

| Decision | Why | Rejected alternative |
|---|---|---|
| **Saga** instead of a distributed transaction | Each service keeps its own DB; nothing blocks on a coordinator | **2PC/XA**: locks held across services, coordinator is a single point of failure, Kafka doesn't do XA with MySQL |
| **Orchestration** (order-service runs the steps) | The whole flow is in one file (`SagaOrchestrator`) and one table (`order_steps`); timeouts and compensation in one place; easy to explain and debug | **Choreography**: no central brain, but the flow is spread over many services, and "who compensates on timeout?" gets hard as steps grow |
| **Reserve stock before charging** | Never charge for something we can't ship; compensating a reservation is free, a refund costs fees | Charge first: refunds on every out-of-stock |
| **Outbox + inbox** | Exactly-once effect with plain MySQL + Kafka | **Kafka transactions** (exactly-once) only cover Kafka-to-Kafka, not the MySQL write. **CDC (Debezium)** reading the binlog is a good upgrade for the relay. |
| **Key = orderId, blocking retry** | Per-order ordering, which tombstones and compensations rely on | Non-blocking retry topics: better throughput, but they reorder messages |
| **Fail-fast authorize, never-give-up refund** | Customer-friendly and money-safe | Queueing authorizations: customers wait with no answer |
| **Double-entry, append-only ledger** | Auditable; a refund is a new fact; invariants are checkable | Updating a `balance` column: no history, easy to corrupt |
| **One MySQL server, separate databases + users** | Real isolation, cheap locally | One shared schema: services couple through tables |

---

## 17. How to run it

```bash
cd payments-saga
docker compose up -d                       # MySQL (3 DBs), Kafka (KRaft), Jaeger
mvn -q -DskipTests install                 # build all modules
java -jar inventory-service/target/inventory-service-0.1.0-exec.jar &
java -jar payment-service/target/payment-service-0.1.0-exec.jar &
java -jar bank-simulator/target/bank-simulator-0.1.0-exec.jar &
java -jar order-service/target/order-service-0.1.0-exec.jar &
# or everything in Docker (images ~400 MB, run as non-root uid 10001):
docker compose --profile apps up -d --build

mvn verify                                  # 20 unit + 10 end-to-end tests (needs Docker for Testcontainers)
pip install httpx
N=2000 C=100 python3 scripts/load.py                         # clean load test
N=2000 C=100 FAILURE=0.3 LOST=0.2 python3 scripts/load.py    # with a misbehaving bank
```

Build with `mvn clean …` after renaming or deleting resource files. Maven doesn't remove stale files from `target/`,
and one of those broke the e2e suite (§19.6).

**Try it with curl:**

```bash
# place an order (run it twice: the second call returns the same order, 200, Idempotent-Replayed: true)
curl -i -X POST localhost:8081/api/orders -H 'content-type: application/json' -H 'Idempotency-Key: demo-1' \
     -d '{"customerId":"priya","items":[{"sku":"PS5","qty":1}]}'
curl -s localhost:8081/api/orders/<id>              # status + step timeline
curl -s localhost:8081/api/orders/stats             # outcomes, saga latency p50/p95/p99, duplicates, timeouts

# a declined card -> watch the stock come back
curl -X POST localhost:8081/api/orders -H 'content-type: application/json' -H 'Idempotency-Key: demo-2' \
     -d '{"customerId":"broke-bob","items":[{"sku":"PS5","qty":1}]}'

# make the bank fail 60 % of calls -> retries, then the circuit opens
curl -X PUT localhost:8084/api/bank/chaos -H 'content-type: application/json' \
     -d '{"failureRate":0.6,"lostReplyRate":0,"latencyMs":0}'
curl -s localhost:8083/api/payments/stats           # circuit state, declines by reason

# lost replies: charged at the bank, reply dropped -> retry still charges once
curl -X PUT localhost:8084/api/bank/chaos -H 'content-type: application/json' \
     -d '{"failureRate":0,"lostReplyRate":0.5,"latencyMs":0}'

curl -X POST localhost:8081/api/orders/<id>/cancel   # refund + restock a confirmed order
curl -s localhost:8082/api/inventory/check           # inventory invariants
curl -s localhost:8083/api/ledger/check              # ledger invariants (ok: true)
curl -s localhost:8084/api/bank/stats                # what the bank thinks happened
open http://localhost:16686                          # Jaeger: one trace per order
```

**API cheat sheet:**

| Service | Endpoint | What |
|---|---|---|
| order :8081 | `POST /api/orders` (+ `Idempotency-Key`) | place an order → 202 (or 200 replay, 422 key reused, 400) |
| | `GET /api/orders/{id}` · `GET /api/orders` · `GET /api/orders/stats` | one order with timeline · recent · outcomes and latency |
| | `POST /api/orders/{id}/cancel` | refund + restock (only CONFIRMED; else 409) |
| inventory :8082 | `GET /api/inventory` · `PUT /api/inventory/{sku}` `{"total":N}` · `GET /api/inventory/check` | stock · restock · invariants |
| payment :8083 | `GET /api/payments[/{orderId}]` · `GET /api/ledger/balances` · `GET /api/ledger/check` · `GET /api/payments/stats` | payments · ledger · invariants · circuit breaker |
| bank :8084 | `GET/PUT /api/bank/chaos` · `GET /api/bank/stats` | failure knobs · what the bank saw |
| all | `/actuator/health`, `/actuator/metrics`, `/actuator/prometheus` | probes and metrics |

---

## 18. Demo script (5 minutes)

1. **Happy path:** place an order and show its timeline: created → ReserveStock sent → stock reserved →
   AuthorizePayment sent → authorized → CONFIRMED. Say "three local transactions, no distributed transaction."
2. **Retry the same request** with the same Idempotency-Key: the same order comes back. Change the body with the same
   key: 422.
3. **Declined card** (`broke-bob`): the timeline shows payment declined → ReleaseStock → CANCELLED; the inventory
   check shows the stock came back.
4. **Bank chaos at 60 %:** show `/api/payments/stats` with the circuit going `OPEN`, orders cancelled with
   `CIRCUIT_OPEN`, and nobody charged. Turn chaos off: after 5 s it goes half-open, then closed.
5. **Lost replies at 50 %:** the bank stats show duplicate calls, but `uniquePayments` equals our authorized count.
   "Retries are only safe because the bank is idempotent."
6. **Kill payment-service** mid-run, then restart it: orders continue, or time out and compensate. None stuck.
7. **Cancel a confirmed order:** refund journal in the ledger, stock back, `/api/ledger/check` → `ok: true`.
8. **Jaeger:** one trace for the order across order, inventory and payment, with the bank call as an HTTP client
   span (§12). Point at the gaps between spans: "that's the outbox relay's 50 ms polling."
9. **Load test with chaos** (`FAILURE=0.3 LOST=0.2`): all invariants PASS, and "the bank reconciled with our ledger
   4 s after the last saga".

---

## 19. What broke on the first real run, and how I fixed it

Everything compiled and the unit tests passed, but running the whole system found eight bugs. None were in the core
saga logic: the outbox, inbox, compensations and ledger held up under every test. They were in the places where
components meet: Spring proxies, configuration, the test harness, tracing and time zones. It shows **why you run the system and don't stop at unit tests**.

Every story follows the same pattern: **symptom → how I found the cause → fix → lesson.**

### 21.1 The stats endpoint returned 500: a Spring proxy trap

- **Symptom.** `GET /api/orders/stats` → 500: `NullPointerException: "this.saga.ignored" is null`.
- **Cause.** `SagaOrchestrator` has `@Transactional` methods, so Spring injects a **CGLIB proxy**: a generated
  subclass that wraps method calls in a transaction. The controller read a package-private **field**
  (`saga.ignored`). Fields aren't proxied: it read the proxy object's own copy, which was never initialised (null).
  Only method calls are forwarded to the real object. The unit test passed because it builds a plain
  `new SagaOrchestrator(...)` with no proxy.
- **Fix.** Make the counters private and read them through methods (`ignoredCount()`, `timeoutCount()`).
  `PaymentService` already did it that way (`counters()`).
- **Lesson.** Never reach into a Spring bean's fields from another bean. Unit tests that construct objects directly
  can't catch proxy bugs; integration tests can.

*Q: "Why are fields on the proxy null?"* CGLIB creates the proxy subclass with Objenesis, skipping the
constructor, so the proxy's fields are never initialised. The proxy only overrides methods.

### 21.2 About 10 % of orders timed out on the stock step, with a healthy bank

- **Symptom.** First 2,000-order load test: 210 orders `CANCELLED` with `TIMEOUT_STOCK`, saga p50 12 s.
  Correctness held: every invariant passed and the timeouts compensated cleanly.
- **How I found it.** I measured each hop with the timestamps the design already stores: outbox `created_at →
  published_at` (the relay was fine, ~45–125 ms on average) and the producer's `published_at` → the consumer's inbox
  `processed_at`. Consumer lag was 3.6 s on average (max 7.7 s) into inventory and 2.7 s back into order-service, but
  only 0.17 s into payment. So the **consumers** couldn't keep up.
- **Cause.** Listener concurrency was 3 threads for 6 partitions: each thread handled two partitions in series. A
  Spring Kafka listener metric showed 16–25 ms per message, mostly commit fsync (Docker Desktop's disk) and row locks
  on the 4 hot SKU rows.
- **Fix.** Concurrency = partition count (6). `TIMEOUT_STOCK` went 210 → **0**, p50 12.3 s → 8.0 s.
- **What I deliberately did *not* do.** Relaxing fsync made it much faster (153 → 241 sagas/s), which confirmed the
  diagnosis, and I turned it straight back on. In a payments system, losing the last second of commits on a crash
  isn't a performance knob.
- **Lesson.** Measure before tuning. The outbox/inbox timestamps doubled as a free per-hop latency profiler.

*Q: "Why not just raise the timeout?"* Then a real outage takes longer to compensate. The deadline should
reflect the business ("tell the customer within 10 s"), and capacity should be sized to meet it.
*"Why not 12 threads?"* A partition is read by one consumer of the group at a time, so threads beyond the partition
count sit idle. To go further, add partitions.

### 21.3 The circuit breaker tripped on random noise and threw away 25 % of orders

- **Symptom.** The bank was only mildly flaky (10 % failures + 10 % lost replies, so about 19 % of attempts fail),
  yet 508 of 2,000 orders were cancelled with `CIRCUIT_OPEN`.
- **Cause.** The threshold was 50 % of the **last 20 calls**. Retry wraps the breaker, so every attempt counts. With
  a 19 % failure rate, a window of 20 occasionally crosses 50 % by chance: about a 0.2 % chance per window, but
  windows slide with every call, so across thousands of calls it happens. Once open, the breaker rejects **every**
  order for 5 s, which at this rate is ~800 orders.
- **Fix.** Window 100 calls, minimum 50. Result: `CIRCUIT_OPEN` 508 → **0** under mild chaos. It still opens under
  heavy chaos (50 % failures), which the e2e test proves. That test needed 25 orders instead of 15 to reach the new
  50-call minimum.
- **Lesson.** A circuit breaker is a statistical detector. Small windows are fast but noisy, and the cost of a false
  positive is every request during the open period.

*Q: "Count-based or time-based window?"* Time-based (e.g. the last 10 s) behaves the same at any traffic
level. Count-based is simpler, but at low traffic 100 calls can span minutes. Production would likely use time-based
with a minimum call count.

### 21.4 "Books don't match the bank": a false alarm, but a real lesson about eventual consistency

- **Symptom.** Under heavy chaos the load test reported that the bank held 924,975 cents and our ledger 291,978,129.
- **How I checked it** (rather than assuming it was a test artifact). Our number included earlier runs, since MySQL
  keeps them, while the bank simulator's memory had reset when I restarted it. A minute later, counting only this
  run, the bank showed exactly as many approved payments as we had confirmed orders. The difference had been **voids
  still in flight**. Payments with an unknown outcome are declined, and a `VoidAtBank` is queued in the same
  transaction and retried until the bank accepts it. Those voids pass through the same circuit breaker, so they
  drained only after it closed.
- **Fix (in the harness).** Snapshot both books before the run and compare deltas. Replace the fixed `sleep(3)` with
  polling until they match, and **report the convergence time** (0–5 s measured).
- **Lesson.** A system that's eventually consistent needs tests that are too: assert "converges within N seconds",
  not "equal right now". That convergence time is itself a metric worth alerting on.

*Q: "Why queue a void even when the circuit was open and the bank was never called?"* Because with retry
wrapping the breaker, an earlier attempt of the **same** call may have reached the bank before the circuit opened
mid-retry. A void is idempotent and cheap: at worst it leaves a `VOIDED` tombstone at the bank.

### 21.5 The e2e suite couldn't start: the bank wanted a database

- **Symptom.** `Failed to determine a suitable driver class` while starting the bank simulator.
- **Cause.** The e2e test runs all four services in one JVM, so they share a classpath. The MySQL driver and Spring
  JDBC are there (for the other three), so Spring Boot auto-configures a `DataSource` for the bank too, with no URL.
- **Fix.** The bank's config now says what it doesn't use: `spring.autoconfigure.exclude` for the DataSource and Kafka
  auto-configuration.
- **Lesson.** Auto-configuration reacts to whatever is on the classpath. A service that runs fine alone can behave
  differently when packaged with others.

### 21.6 The payment service ran the *inventory* service's seed script

- **Symptom.** `Table 'payments.products' doesn't exist`, raised while inserting PS5s into the **payments** database.
- **Cause.** Two problems stacked. (1) The resources had once been called `schema.sql`, `data.sql` and
  `application.yml` and were later renamed per service, but **Maven never deletes files from `target/`**, so the old
  copies were still in every jar. (2) payment-service didn't set `spring.sql.init.data-locations`, so Boot used its
  default, `classpath:data.sql`, and in the shared classpath it found inventory's stale copy.
- **Fix.** `mvn clean`. Also payment-service now names its own seed file explicitly
  (`optional:classpath:payment-data.sql`), so it can never fall back to another service's.
- **Lesson.** Implicit defaults plus a shared classpath is a trap. CI was safe (a fresh checkout every time), but a
  developer's machine wasn't. Be explicit about which files belong to whom.

### 21.7 Tracing: the bank call was invisible, and real traces were buried in noise

- **Symptom 1.** In Jaeger the payment consumer span took 97 ms with no child span for the bank call.
  **Cause:** `BankClient` built its client with the static `RestClient.builder()`, which isn't connected to Spring's
  observation registry, so it created no span and sent no `traceparent`. **Fix:** inject Boot's auto-configured
  `RestClient.Builder`. The bank call now shows up as an `http post` span (36 ms).
- **Symptom 2.** 299 of the 300 most recent traces had one span each. **Cause:** Spring Boot traces every
  `@Scheduled` run. The outbox relay ticks every 50 ms in each of three services, so about 60 empty traces a second
  were exported, and Jaeger's search window held only a few seconds of real traffic. **Fix:**
  `management.observations.enable.tasks.scheduled: false`. The relay still continues each *message's* trace from the
  stored `traceparent`. After the fix: one order → exactly one trace.
- **Lesson.** Check traces as part of the test, not as a screenshot afterwards. Both bugs were silent: nothing
  failed; the observability just quietly lied.

### 21.8 The serious one: timestamps depended on the server's time zone

- **Symptom.** Once the services ran in Docker, the stats endpoint counted **every** order ever placed instead of
  the current run. `ORDER BY created_at DESC` put an older order "after" a newer one.
- **Cause.** `created_at` and `deadline_at` are MySQL `DATETIME`, which stores **no time zone**. The JDBC driver
  converted each Java `Instant` to wall-clock time **in the time zone of the JVM writing it**. My laptop (IST,
  +05:30) and the containers (UTC) stored the same instant 5.5 hours apart.
- **Why it's serious.** The timeout sweeper compares `deadline_at` to now. In a mixed fleet (a rolling deploy, or one
  node with a different zone), deadlines written by one zone and read by another are off by hours. Either timeouts
  fire hours late (orders stuck in `PAYMENT_PENDING`), or **every in-flight order looks overdue at once** and gets
  compensated. Unit tests and UTC-only CI could never catch it.
- **Fix.** Pin every connection to UTC in the shared config: `connectionTimeZone=UTC` and
  `forceConnectionTimeZoneToSession=true`. The second makes MySQL's own `CURRENT_TIMESTAMP` defaults (outbox, inbox,
  step timeline) UTC too, so they agree with values written from Java. Verified by writing one order from a UTC
  container and one from an IST JVM: both stored the correct UTC time.
- **Regression guard.** The e2e suite now runs with `-Duser.timezone=Asia/Kolkata`, so CI (UTC) can't hide such a
  bug again.
- **Lesson.** Store time in UTC and make that explicit in configuration, not dependent on a server default. Test in
  a non-UTC zone. (`TIMESTAMP` columns or a UTC-pinned connection both work. The point is to choose, not to inherit.)

*Q: "Why not use `TIMESTAMP` instead of `DATETIME`?"* `TIMESTAMP` is stored as UTC and converted using the
session time zone, so it has the same dependence on the session's zone, plus a 2038 limit. Pinning the connection
zone fixes both column types.

### What these eight have in common

| # | Bug | Found by | Would unit tests catch it? |
|---|---|---|---|
| 1 | Field read through a Spring proxy | first curl of an endpoint | No: no proxy in a unit test |
| 2 | Too few consumer threads → timeouts | load test + per-hop timestamps | No: needs real load |
| 3 | Breaker window too small | chaos load test | No: statistical, needs volume |
| 4 | Reconciliation compared the wrong things | chaos load test | No: harness bug |
| 5 | Bank auto-configured a database | e2e suite | No: only on a shared classpath |
| 6 | Stale `data.sql` + implicit default | e2e suite | No: only with stale build output |
| 7 | Missing / noisy trace spans | reading Jaeger | No: nothing fails |
| 8 | Time zone in `DATETIME` | running in Docker (UTC) after the laptop (IST) | No: CI is UTC |

