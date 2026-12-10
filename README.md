# reliable-command

[![crates.io](https://img.shields.io/crates/v/reliable-command.svg)](https://crates.io/crates/reliable-command)
[![docs.rs](https://img.shields.io/docsrs/reliable-command)](https://docs.rs/reliable-command)
[![CI](https://github.com/FreeSideNomad/reliable-command/actions/workflows/ci.yml/badge.svg)](https://github.com/FreeSideNomad/reliable-command/actions/workflows/ci.yml)
[![MSRV 1.85](https://img.shields.io/badge/MSRV-1.85-blue.svg)](Cargo.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A command bus on PostgreSQL and [pgmq](https://github.com/pgmq/pgmq) 1.13 or later, after
the Java library [jrcmd](https://github.com/FreeSideNomad/jrcmd).

- **Order per group.** Each message belongs to a FIFO group (an account, an order, a
  customer). A group's messages run one at a time, in the order sent; different groups run in
  parallel. The read takes what pgmq's `read_grouped_head` would, but through an index on
  (group, message id), so its cost does not grow with the queue's depth while there are free
  heads among the 1,000 oldest visible messages; past that it falls back to pgmq's read.
- **Retries.** A transient failure is retried after a backoff (10 s, then 60 s; 3 attempts by
  default, as jrcmd). The group waits meanwhile.
- **Troubleshooting queue (TSQ).** A message that cannot complete is parked: it stays at the
  head of its group, so the group keeps its order, until an operator retries it (it runs
  again, before the rest of its group) or cancels it (your handler records what that means).
- **Leases.** Every write after a read (delete, retry, park) applies only while the message's
  read count is the one the worker read, so a worker whose lease expired changes nothing. The
  read count only grows (an operator's retry restarts the attempts, not the count), so a
  lease is never valid twice.
- **Schema.** The crate's tables live in schema `reliable`, as numbered SQL migrations:
  validate on start, migrate when the role may, or print the SQL for a DBA.

## Use

```rust,no_run
use reliable_command::queue::Queue;
use reliable_command::schema::{self, OnStart};
use reliable_command::worker::{self, Config, Failure, Handler};
use serde_json::{json, Value};
use tokio_postgres::{Client, NoTls};

struct Ship;

impl Handler for Ship {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        // do the work and commit it; return Err(Failure::Transient(..)) to retry,
        // Err(Failure::Permanent(..)) to park the message for an operator
        Ok(())
    }
}

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let (mut c, connection) = tokio_postgres::connect("postgres://localhost/app", NoTls).await?;
tokio::spawn(connection);
let q = Queue::new("orders")?;
// Validate checks the schema and that the role may use the queue; Migrate also applies
// missing migrations and creates the queue
schema::prepare(&mut c, OnStart::Validate, &[&q]).await?;
q.send(&c, &json!({ "order": 7, "action": "ship" }), "order:7").await?;
let (_stop_tx, stop) = tokio::sync::watch::channel(false);
worker::run(&mut c, &q, &Ship, &Config::default(), stop).await?;
# Ok(()) }
```

A handler must be **idempotent**: a message can run more than once, for example when a worker
dies after the handler commits but before the message is deleted. Use your own command id
and record its outcome in the handler's transaction.

A handler must also **finish within the visibility** (`Config::visibility_secs`, 30 s): after
that another worker reads the message, and a message read more than `max_attempts` times
without finishing is parked. `worker::run` sets `statement_timeout`
(`Config::statement_timeout_secs`, 20 s) on its connection, so a statement stuck on a lock
fails as a transient error, and is retried, while the worker still holds the message.

Run `worker::run` under a supervisor that restarts it on a fresh connection: it returns on
a database error. Run several workers (each with its own connection) for parallelism.

### Operators

`tsq::list` shows the open entries: the message, its group, why it failed, how many attempts,
and when. `tsq::retry` runs it again; `tsq::cancel` calls your handler's `cancelled` in the
same transaction that deletes the message, so the cancellation can be recorded (an event, a
rejection) atomically.

## Schema and privileges

pgmq is a prerequisite. `schema::migrate` installs it when it is available to the server and
the role has `CREATE` on the database; otherwise a DBA runs `CREATE EXTENSION pgmq` (or pgmq's
SQL install).

| On start | What happens |
|---|---|
| `OnStart::Validate` | Reads only. Fails if pgmq is missing or too old, a migration is missing or was changed, a queue given is missing, or the role lacks a privilege it needs on the schemas, `reliable.tsq` or a queue's table (the error names each). |
| `OnStart::Migrate` | Applies what is missing, under an advisory lock (instances may start together), and creates the queues given if missing; then validates. If the role may not, nothing changes and the error names the missing privilege. |

The role that migrates needs `CREATE` on the database, or a schema `reliable` it may create in
(a DBA can run `CREATE SCHEMA reliable AUTHORIZATION app_role`). The role that runs workers
needs `USAGE` on schemas `pgmq` and `reliable`, `SELECT` on `reliable.schema_history` and
`pgmq.meta`, `SELECT, INSERT, UPDATE` on `reliable.tsq` and `USAGE` on its sequence, and
`SELECT, INSERT, UPDATE, DELETE` on each queue's table (`pgmq.q_<name>`). The simplest setup
is one role that owns both schemas.

Migrations only add, and can be run again safely, so an older version of the crate runs on a
newer schema (`Status::Ahead`). Their checksums are kept in `reliable.schema_history`, the
crate's own, so it never mixes with your application's migrations.

### Without the application

With the `cli` feature (`cargo install reliable-command --features cli`):

```text
reliable-command schema status [QUEUE..]   check the schema and the queues (DATABASE_URL)
reliable-command schema migrate [QUEUE..]  apply what is missing, create the queues
reliable-command schema sql [--from N]     print the migrations after N, for psql
reliable-command queue create NAME         create a queue if missing (DATABASE_URL)
reliable-command queue sql NAME            print the SQL that creates a queue
```

## Tests

The tests start `ghcr.io/pgmq/pg17-pgmq:v1.13.2` with testcontainers, so they need Docker:
`cargo test --all-features`.

## Licence

MIT
