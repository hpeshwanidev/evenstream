# evenstream

An event-driven payment pipeline built so that each payment takes effect once, even when messages repeat, a service crashes or the bank stops answering.

The bank is simulated. No real money moves.

```mermaid
flowchart LR
    client[Client] -->|POST /payments| pay[Payment service]
    pay -->|outbox| req([payment-requests])
    req --> set[Settlement service]
    set <--> bank[Simulated bank]
    set -->|outbox| res([payment-results])
    res --> pay
    res --> note[Notification service]
    note -->|signed webhook| client
```

Java 25, Spring Boot 4.1, Kafka, PostgreSQL and Testcontainers. Each service has its own database.

## Run it

You need Docker.

```sh
docker compose up --build
```

Create a payment, then read it:

```sh
curl -i localhost:8080/payments \
  -H 'Client-Id: alice' -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"amountCents": 2500, "currency": "CAD"}'

curl localhost:8080/payments/PAYMENT_ID -H 'Client-Id: alice'
```

Sending the first command again returns the same payment. An amount ending in 13 cents is declined.

| To see | Run |
| --- | --- |
| Webhooks received | `curl localhost:8083/demo/webhooks` |
| A bank that loses half its answers | `curl -X PUT localhost:8083/bank/faults -H 'Content-Type: application/json' -d '{"down":false,"loseResponses":0.5,"delayMillis":0}'` |
| Settlements waiting for a person | `curl localhost:8081/settlements` |
| Differences from the bank's records | `curl localhost:8081/reconciliation` |
| Metrics | `curl localhost:8081/actuator/prometheus` |

## How it holds up

| Problem | Answer |
| --- | --- |
| A request is sent twice | A unique idempotency key per client |
| A crash between saving and publishing | An outbox written in the same transaction |
| A message is delivered twice | Unique constraints in each service's database |
| The bank does not answer | Ask again with the same reference; after 20 tries, a person decides |
| A worker dies mid-call | Its lease expires and another worker takes over |
| A message cannot be read | It moves to a dead-letter topic |

## Tests

With JDK 25 and Docker:

```sh
./gradlew build
```

The tests use real PostgreSQL and Kafka. The end-to-end tests run each service as its own process, kill them while payments are in flight, pause Kafka, and check that every payment reached the bank exactly once.

## Measured

About 250 payments per second on a 4 CPU machine running everything at once. See [the load test](docs/load-test.md) for the method, latency and recovery times.

## Limits

- Delivery is at least once. The effect happens once only because the bank returns the same answer for the same reference.
- There is no authentication: `Client-Id` is trusted, and the ports listen on localhost only.
- One Kafka broker, so losing a broker in a cluster is not covered.
- Webhooks go to one configured endpoint.
- The simulated bank keeps its records in memory.

See [the design](docs/design.md) for the decisions behind all this. [evenledger](https://github.com/hpeshwanidev/evenledger) is the companion project that keeps a ledger.
