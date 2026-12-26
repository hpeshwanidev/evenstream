# Design

This pipeline accepts a payment, sends it to a simulated bank and reports the result. Each payment takes effect once, even when messages repeat, a service crashes or the bank stops answering.

## Scope

Version 1 includes:

- An HTTP API to create a payment and read its status.
- Three Spring Boot services that share work through Kafka, each with its own PostgreSQL database.
- A simulated bank that can accept, reject, delay or drop a request.
- Signed webhooks that report each result.
- A check that compares every payment with the bank’s records.
- Tests that crash services mid-payment and prove nothing was lost or paid twice.

It leaves out real money, account balances, several currencies, a web interface, Kubernetes and a hosted demo. Everything starts on one machine with one Docker Compose command.

**Connection to evenledger:** evenledger owns balances, and this pipeline owns the trip to the bank. evenledger can later send a withdrawal here and settle or return the hold when the webhook arrives. Version 1 runs without evenledger, so neither project blocks the other.

## Architecture

```mermaid
flowchart TD
    client[Client] -->|POST /payments| pay[Payment service]
    pay -->|outbox relay| req([payment-requests])
    req --> set[Settlement service]
    set <-->|payment ID| bank[Simulated bank]
    set -->|outbox relay| res([payment-results])
    res -->|status update| pay
    res --> note[Notification service]
    note -->|signed webhook| client
```

1. The payment service saves the payment and an outbox row in one database transaction, then answers `202 Accepted`.
2. A relay reads unsent outbox rows, publishes them to Kafka and marks them sent.
3. The settlement service stores the request in its own database before it confirms the Kafka message. A worker then calls the bank.
4. The bank’s answer and a result event are saved together, and a second relay publishes the event.
5. The payment service updates the status, and the notification service sends the webhook.

The payment ID is the Kafka message key and the bank reference. It stays the same on every retry.

## Payment lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> IN_FLIGHT: worker lease
    IN_FLIGHT --> PENDING: no clear answer
    IN_FLIGHT --> SETTLED: bank accepted
    IN_FLIGHT --> REJECTED: bank refused
    IN_FLIGHT --> NEEDS_REVIEW: retry limit reached
    NEEDS_REVIEW --> PENDING: operator retries
```

A timeout is not a rejection, because the bank may already have sent the money. The worker asks again with the same reference. After the retry limit, a person decides, and the pipeline never guesses.

Clients see a simpler status: `PROCESSING`, `SETTLED` or `REJECTED`. A payment under review still shows `PROCESSING`.

Every event carries the same fields:

| Field | Purpose |
| --- | --- |
| `event_id` | Lets a consumer recognise a repeated message |
| `type` and `version` | Lets the format change without breaking older consumers |
| `payment_id` | Links every event, log line and bank call for one payment |
| `amount_cents` and `currency` | Whole cents, so no rounding errors; CAD only |
| `occurred_at` | When the change was saved, not when it was published |

## Data model

Database constraints stop duplicates, so the guarantee does not depend on application code alone.

| Service | Table | What it stores | Constraint |
| --- | --- | --- | --- |
| Payment | `payments` | Client, amount, status, idempotency key, hash of the request | Unique on client and idempotency key; amount above zero |
| Payment | `outbox` | Events waiting to be published | Unique event ID |
| Payment | `processed_events` | IDs of results already applied | Unique event ID |
| Settlement | `settlements` | Status, attempts, next attempt time, lease, bank answer | One row per payment ID |
| Settlement | `outbox` | Result events waiting to be published | One result per payment ID |
| Notification | `webhook_deliveries` | Payload, attempts, next attempt time, delivery status | One row per event ID |

## What happens when something fails

Kafka can deliver a message more than once, so every step must be safe to repeat.

| Failure | What the pipeline does |
| --- | --- |
| The client sends the same request twice | The same key returns the first payment. The same key with different details returns `409 Conflict`. |
| The payment service crashes after saving | The outbox row is still unsent, so the relay publishes it after the restart. |
| The relay crashes after publishing but before marking the row sent | The event is published again, and consumers ignore the repeat. |
| Kafka is down | Payments are still accepted. Events wait in the outbox and go out when Kafka returns. |
| The settlement service crashes during a bank call | The lease expires, another worker repeats the call with the same payment ID, and the bank returns its first answer. |
| A slow worker finishes after losing its lease | The update applies only if the settlement is still in flight under that lease, so the late answer is dropped. |
| The bank is down or times out | The settlement waits and retries with growing, randomised delays, then moves to `NEEDS_REVIEW`. |
| A message cannot be read | It goes to a dead-letter topic with the reason, so it does not block the messages behind it. |
| A service’s own database is down | The consumer pauses and retries. These messages are valid, so they never go to the dead-letter topic. |
| The client’s webhook endpoint is down | Delivery retries with growing delays. The client can always read the status from the API. |

**The limit of the guarantee:** messages are delivered at least once, and the effect happens once. This relies on the bank returning the same answer for the same reference. If a real bank did not, an unclear answer would need a manual check before any retry.

## Key decisions

| Decision | Alternative | Why |
| --- | --- | --- |
| Save events in an outbox table | Publish to Kafka straight after saving | A crash between the two steps would lose the event. |
| Relay polls the outbox table | Debezium reads the database log | Polling needs no extra system. It adds a short delay and some database load, which the load test will measure. |
| Store bank retries in PostgreSQL | Kafka retry topics | One slow payment never blocks a partition, and waiting payments can be found with a query. |
| Remove duplicates in the database | Kafka transactions | Kafka transactions do not cover a PostgreSQL write or a bank call. |
| Use the payment ID as the message key | Use the client ID | One busy client cannot overload a partition. Events for one payment stay in order; events across payments may not. |
| Three services, one repo | One service, or one repo each | Separate services make the failures real, and one repo keeps setup and shared tests simple. |
| JSON events with a version number | Avro with a schema registry | There are only two event types, and tests in the same repo catch a breaking change. |
| Virtual threads for bank calls | Reactive code | The code stays plain and blocking while many calls wait at once. A fixed limit protects the bank. |

## Tests and measurements

Testcontainers runs real PostgreSQL and Kafka in the tests, so no database or broker is mocked. Version 1 is done when all of these pass:

- Sending one request 100 times at once creates one payment and one bank transaction.
- Publishing every event twice changes no result.
- Killing each service while payments are in flight still ends with one bank transaction per payment.
- Payments accepted during a Kafka outage all finish after it returns.
- A bank timeout never produces a rejection.
- A forged webhook signature fails verification.
- The reconciliation check finds a mismatch planted on purpose.

The load test records payments per second, the time from request to result (median and 95th percentile), and recovery time after a crash. The README will show only measured numbers, with the machine they ran on.

Each service also reports the age of its oldest unsent event, how far its Kafka consumer is behind, and how many payments need review.

## Stack

| Part | Version | Note |
| --- | --- | --- |
| Java | 25 | [Supported by Spring Boot 4.1](https://docs.spring.io/spring-boot/4.1/system-requirements.html) |
| Spring Boot | 4.1.4 | Latest 4.1 release on [Maven Central](https://repo1.maven.org/maven2/org/springframework/boot/spring-boot/maven-metadata.xml); 4.2.1 is also out |
| Spring for Apache Kafka | 4.1.4 | [Set by Spring Boot 4.1.4](https://repo1.maven.org/maven2/org/springframework/boot/spring-boot-dependencies/4.1.4/spring-boot-dependencies-4.1.4.pom) |
| Kafka | 4.2 | Matches the 4.2.2 client that Spring Boot sets |
| Testcontainers | 2.0.5 | Set by Spring Boot |
| Flyway | 12.4.0 | Set by Spring Boot; manages database changes |
| PostgreSQL | 18 | [Supported until November 2030](https://www.postgresql.org/support/versioning); 19 has had only its first release |
| Build and checks | Gradle, Docker Compose, GitHub Actions | Checks run on every pull request |

Local runs use one Kafka broker. That covers a broker restart, but not the loss of a broker in a cluster.

## Build order

Each step is one pull request.

1. Set up the repo, Docker Compose, checks and this design.
2. Accept payments with idempotency keys.
3. Add the outbox and its relay to Kafka.
4. Build the simulated bank with controllable failures.
5. Store settlement requests and ignore repeats.
6. Add the settlement worker with leases, retries and review.
7. Publish results and update the payment status.
8. Send signed webhooks.
9. Handle unreadable messages with a dead-letter topic.
10. Add the reconciliation check.
11. Add the crash and outage tests.
12. Add metrics, run the load test and record the results.
13. Finish the README with diagrams, commands and measured numbers.

Connecting evenledger comes after version 1.
