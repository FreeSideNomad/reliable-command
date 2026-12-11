# Changelog

## 0.2.1

`Queue::read` stops at the first head. 0.2.0 materialised the 1,000 oldest visible messages
on every read, even when the first was free, and the read was planned on every call: under
32 workers in the hptp-ledger load test a read took 7.2 ms (against 4.3 ms with a read that
stopped at the first head) and slowed the acks that wait on its row locks, so throughput
fell from about 2,800/s to about 1,900/s.

- The read walks the primary key from the oldest visible message, at most `READ_WALK` ids,
  and stops at the first message that is the oldest of its group. When none lies within
  that and visible messages lie past it (a parked or retrying head with messages behind it,
  their ids spread by the messages finished since), the read probes each group's first among
  the `READ_WALK` oldest visible messages, as 0.2.0 did; only when that finds none is it
  pgmq's `read_grouped_head`.
- `Queue::prepare_read` and `Queue::read_prepared`: the read prepared once per connection.
  `worker::run` uses them; `worker::run_once_with` is `run_once` with a prepared read.
  A caller that loops on `Queue::read` itself should prepare the read instead: while a
  group is parked, an unprepared read plans two statements per call.

## 0.2.0

`Queue::read` no longer calls pgmq's `read_grouped_head`, which groups the whole queue table
on every call, so its cost grew with the queue's depth (and its dead rows). It takes the same
message, the oldest visible one that is the oldest of its group, through the primary key and
a new index on (group, message id), `pgmq.rc_fifo_<name>`. In the hptp-ledger load test a read
at a 60,000-deep queue fell from about 20 ms to about 2.5 ms. It looks through at most the
1,000 (`READ_WALK`) oldest visible messages and probes only each group's first; when none of
them is a group's head and more messages are visible (a long backlog behind a parked head,
say), the read is pgmq's `read_grouped_head`, as in 0.1.

- `Queue::ensure` creates the index, also on a queue made by 0.1 (this needs the table's
  owner, and locks the table against writes while it is built: on a busy queue, build it
  first with `CREATE INDEX CONCURRENTLY`); `Queue::create_sql` includes it. Several processes
  may call `ensure` at once: it works under an advisory lock on the queue's name, and a
  complete queue takes no lock at all.
- `Queue::has_fifo_index` counts only a valid index on the queue's own table. `ensure`
  leaves an invalid one (a `CREATE INDEX CONCURRENTLY` that failed or is still running) to
  the DBA; `schema::check` fails with the new `SchemaError::QueueIndexInvalid`, which says how
  to replace it.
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
