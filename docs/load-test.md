# Load test

Run it against the stack started by `docker compose up`:

```sh
./gradlew :load-test:run --args="5000 50"   # payments, requests open at once
```

Times are from the payment service's own clock: from the payment being saved to its status becoming final.

## Machine

4 virtual CPUs (Intel Xeon) and 15 GB of memory, running all four services, Kafka, PostgreSQL and the load generator together. The bank answers at once. These numbers describe this setup only.

## Results

5,000 payments, 50 requests open at once, after a warm-up run of 500.

| Run | Payments per second | Median | 95th percentile |
| --- | --- | --- | --- |
| 1 | 221 | 8.6 s | 13.0 s |
| 2 | 257 | 7.9 s | 13.5 s |
| 3 | 254 | 8.3 s | 14.6 s |

Payments arrive faster than they are settled, so most of the time in these numbers is spent waiting in a queue.

## What the first run showed

The first version used one consumer thread per service and committed the offset after every message. It managed 145 payments per second, with a median of 27.6 s. The settlement service was still receiving requests long after the last one had been sent. Using one consumer thread per partition and committing once per batch gave the results above. Committing per batch can redeliver more messages after a crash, which is safe because every consumer ignores repeats.

## Recovery after a crash

The settlement service was killed 5 seconds into a 5,000 payment run and started again 5 seconds later.

| Run | Unfinished at restart | All finished, from restart |
| --- | --- | --- |
| 1 | 5,000 | 45 s |
| 2 | 3,929 | 31 s |
| 3 | 3,898 | 31 s |

The time includes the service starting up and Kafka handing its partitions back. Across all the runs above, 30,500 payments produced 30,500 bank transfers, and reconciliation reported no mismatches.
