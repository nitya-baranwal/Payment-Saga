# Payments Saga

A checkout split across microservices: **order**, **inventory** and **payment**, each with its own MySQL database,
talking over Kafka. There is no transaction that spans services, and the system still never charges twice, never
charges without stock, and never leaves an order stuck, even while the bank fails and loses replies.

![The Payments Saga console: every order drawn as its route, with compensations shown as a red path back](docs/images/console.png)

- **Orchestrated saga:** order-service runs an explicit state machine: reserve stock → charge the card → confirm. If
  a step fails, it runs compensations newest-first (release stock, refund).
- **Exactly-once effects over at-least-once delivery:** a transactional outbox (the message commits with the state
  change) plus an idempotent inbox (each message's effect is deduped in the same transaction).
- **Timeouts treated as "unknown":** on a deadline the orchestrator compensates everything that *might* have
  happened. Per-order Kafka ordering and tombstones make that safe against late messages.
- **Money handled like money:** Stripe-style idempotency keys on the API, a double-entry append-only ledger, and a
  bank client with timeouts, retries and a circuit breaker. Retries are safe because every bank call carries an
  idempotency key derived from the order.
- **Observable:** one Jaeger trace per order across every service, including the hop through the outbox.

```
 client ── POST /api/orders (Idempotency-Key) ──► ORDER-SERVICE (orchestrator, state machine)
                                                     │ one tx: order + idempotency key + outbox
                                                     ▼
         Kafka inventory.commands ──► INVENTORY ── StockReserved / Rejected ──► inventory.events ─┐
                                                                                                  │
                                                     ┌────────────────────────────────────────────┘
                                                     ▼
                                    ORDER-SERVICE ── AuthorizePayment ──► payment.commands
                                                                               │
                                     PAYMENT ──HTTP (retry + circuit breaker)──► BANK simulator
                                        │ double-entry ledger                     (fail / lose replies / slow)
                                        ▼
                         payment.events ──► ORDER-SERVICE: CONFIRMED, or compensate → CANCELLED
```

## Results (measured)

These ran on a MacBook with everything in Docker Desktop and MySQL fsyncing every commit, using 2,000 orders per
run, 20 % of them from customers the bank declines. The method and the full table are in
[EXPLAINER.md §15](EXPLAINER.md#15-the-invariants-the-whole-systems-definition-of-correct).

| Scenario | Result |
|---|---|
| One order, idle system | **0.24–0.42 s** click → `CONFIRMED` across 3 services and 4 Kafka hops (two Jaeger traces) |
| Sustained throughput | **~300 sagas/s**, saga p50 1.3 s / p99 2.3 s (8 concurrent clients) |
| Bank fails 30 % of calls and loses 20 % of replies | every invariant holds; bank and ledger match **to the cent** 4.2 s after the last saga |
| Lost replies across chaos runs | **365** charged-but-unanswered calls, **301** retried with the same key, **0** double charges |
| Tests | **30**: 20 unit tests plus 10 end-to-end tests on real MySQL + Kafka (Testcontainers), invariants checked after every test |

The invariants checked after every run:
- every order ends `CONFIRMED` or `CANCELLED`;
- for every product, `available + allocated = total`;
- the ledger sums to zero, with no duplicate journals;
- the bank's approved-and-not-refunded total equals our revenue.

![One order's trace in Jaeger: 16 spans across order, inventory and payment, 240 ms](docs/images/trace.png)

*One order in Jaeger: HTTP request → outbox relay → inventory → order → payment (including the bank call) → order.
The trace context is stored in each outbox row, so it survives the asynchronous hop.*

## What the first real run found

Everything compiled and the unit tests passed. Running the whole system under load and chaos still found
**eight bugs**, none of them in the saga logic. All were at the seams between components, and none would show up in
unit tests:

| Bug | Fix |
|---|---|
| Timestamps stored in the **JVM's local time zone**: an IST laptop and UTC containers disagreed by 5.5 h on order deadlines | Pin JDBC to UTC; the e2e suite now runs in `Asia/Kolkata` so UTC-only CI can't hide it |
| Circuit breaker tripped on random noise with a 19 %-flaky bank, **cancelling 25 % of orders** | Window of 20 → 100 calls: 508 false cancellations → 0 |
| 10 % of orders timed out under load with a healthy bank | Found by per-hop lag from outbox/inbox timestamps; consumer threads = partitions: 210 timeouts → 0 |
| Bank calls missing from traces, and 60 empty traces/s burying real ones | Observed `RestClient.Builder`; stop tracing `@Scheduled` ticks |
| A field read through a Spring CGLIB proxy → NPE | Read through methods |
| …and three test-harness and classpath issues | [EXPLAINER.md §19](EXPLAINER.md#19-what-broke-on-the-first-real-run-and-how-i-fixed-it) |

## Run it

You need JDK 21, Maven, Docker, and Python 3 for the load test.

```bash
docker compose --profile apps up -d --build   # MySQL, Kafka (KRaft), Jaeger + the 4 services
open http://localhost:8081                     # console: place orders, break the bank, watch the sagas
open http://localhost:16686                    # Jaeger: one trace per order

mvn verify                                     # 20 unit + 10 end-to-end tests (Testcontainers)

pip install httpx
N=2000 C=100 FAILURE=0.3 LOST=0.2 python3 scripts/load.py   # load + bank chaos, then checks every invariant
```

To run the services on the host instead: `docker compose up -d` (infrastructure only), `mvn install`, then
`java -jar <service>/target/<service>-0.1.0-exec.jar` for each service. EXPLAINER.md §17 has curl examples for every
flow and an API cheat sheet.

## What's where

| Path | What |
|---|---|
| `common/` | Message contracts, `OutboxWriter`, `OutboxRelay`, `Inbox`, Kafka error handling (blocking retry, poison → DLT) |
| `order-service/` :8081 | API + idempotency keys, `SagaOrchestrator` (state machine), `TimeoutSweeper`, console UI |
| `inventory-service/` :8082 | Reserve / release with sorted row locks (no deadlocks), tombstones for late commands |
| `payment-service/` :8083 | `BankClient` (Resilience4j), double-entry `Ledger`, voids for "outcome unknown" charges |
| `bank-simulator/` :8084 | Idempotent fake card processor with chaos knobs: failures, lost replies, latency |
| `e2e-tests/` | All four services in one JVM on real MySQL + Kafka: outages, lost replies, poison messages, a service killed mid-saga |
| `scripts/load.py` | Load + chaos test that waits for every saga and checks every invariant |
| `.github/workflows/ci.yml` | `mvn verify`, then one image per service, pushed to GHCR on main |

**[EXPLAINER.md](EXPLAINER.md)** walks through everything step by step: the outbox and inbox, timeouts, ordering,
idempotency keys, the ledger, the circuit breaker, tracing, the data model, every failure mode, design decisions and
the alternatives rejected, and the bugs above in detail.

## Stack

Java 21 · Spring Boot 3.5 · Spring Kafka · Apache Kafka 3.9 (KRaft) · MySQL 8.4 · Resilience4j · Micrometer Tracing /
OpenTelemetry · Jaeger · Testcontainers · Docker · GitHub Actions
