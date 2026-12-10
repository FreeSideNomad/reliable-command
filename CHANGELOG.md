# Changelog

## 0.2.0

`Queue::read` no longer calls pgmq's `read_grouped_head`, which groups the whole queue table
on every call, so its cost grew with the queue's depth (and its dead rows). It takes the same
message, the oldest visible one that is the oldest of its group, through the primary key and
a new index on (group, message id), `pgmq.q_<name>_fifo`. In the hptp-ledger load test a read
at a 60,000-deep queue fell from about 20 ms to about 2.5 ms.

- `Queue::ensure` creates the index, also on a queue made by 0.1 (this needs the table's
  owner); `Queue::create_sql` includes it.
- `schema::check` fails with the new `SchemaError::QueueIndexMissing` for a queue without it.
- `Queue::read_sql` and `Queue::fifo_index` show the read's SQL and the index's name, for a
  DBA's `EXPLAIN`.

Documentation: compiled examples for the crate (an application with four workers), sending in
a transaction, reading by hand, a transactional `Handler` with `cancelled`, `Config`, the
TSQ operator's tools, and validating the schema for a DBA.

Upgrading: run `reliable-command queue create <name>` (or `prepare` with
`OnStart::Migrate`) for each queue once, as its owner.

## 0.1.1

A documentation link to docs.rs and README badges
(crates.io, docs.rs, CI, MSRV, licence). serde_json 1.0.157 or later, for RUSTSEC-2026-0649
and RUSTSEC-2026-0650. No code changes.

## 0.1.0

First release: FIFO groups on pgmq 1.13, workers with retries and backoff, read-count leases,
the troubleshooting queue (parking, retry, cancel), schema `reliable` with validated,
privilege-aware migrations, and the `reliable-command` CLI (`cli` feature).
