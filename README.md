# evenstream

An event-driven payment pipeline built so that each payment takes effect once, even when messages repeat, a service crashes or the bank stops answering.

The bank is simulated. No real money moves.

**Status:** in progress. The services start and connect to PostgreSQL and Kafka; payments are not implemented yet.

It is a companion to [evenledger](https://github.com/hpeshwanidev/evenledger), which keeps the ledger. See [the design](docs/design.md).
