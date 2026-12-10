//! A command bus on PostgreSQL and [pgmq](https://github.com/pgmq/pgmq) (1.13 or later).
//!
//! - [`queue`]: send messages into FIFO groups; a group's messages run one at a time, in the
//!   order sent (what pgmq's `read_grouped_head` takes, read through an index).
//! - [`worker`]: read a message, run it through your [`worker::Handler`], then delete it, retry
//!   it after a backoff, or park it in the troubleshooting queue.
//! - [`tsq`]: the troubleshooting queue. A parked message keeps its group waiting until an
//!   operator retries or cancels it.
//! - [`schema`]: the crate's own tables, in schema `reliable`: validate them on start, migrate
//!   them when the role may, or print the SQL for a DBA.
//!
//! A handler must be idempotent: a message can run more than once (a worker that dies after
//! the handler commits, or a lease that expires while the handler runs).
//!
//! # Example
//!
//! An application that ships orders: it prepares the schema and the queue, sends a command
//! for order 7, and runs four workers until Ctrl-C.
//!
//! ```rust,no_run
//! use reliable_command::is_transient;
//! use reliable_command::queue::Queue;
//! use reliable_command::schema::{self, OnStart};
//! use reliable_command::worker::{self, Config, Failure, Handler};
//! use serde_json::{json, Value};
//! use tokio_postgres::{Client, NoTls};
//!
//! /// Ships an order. Idempotent: shipping a shipped order changes nothing.
//! struct Ship;
//!
//! /// A database error that may pass (a lost connection, a deadlock) is retried; any other
//! /// parks the message for an operator.
//! fn failure(e: tokio_postgres::Error) -> Failure {
//!     if is_transient(&e) {
//!         Failure::Transient(e.to_string())
//!     } else {
//!         Failure::Permanent(e.to_string())
//!     }
//! }
//!
//! impl Handler for Ship {
//!     async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
//!         let Some(order) = body["order"].as_i64() else {
//!             return Err(Failure::Permanent(format!("no order id in {body}")));
//!         };
//!         c.execute(
//!             "UPDATE orders SET shipped = true WHERE id = $1 AND NOT shipped",
//!             &[&order],
//!         )
//!         .await
//!         .map_err(failure)?;
//!         Ok(())
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let url = std::env::var("DATABASE_URL")?;
//!     let q = Queue::new("orders")?;
//!
//!     // once, as a role that may change the schema: the migrations, the queue, its index
//!     let (mut admin, connection) = tokio_postgres::connect(&url, NoTls).await?;
//!     tokio::spawn(connection);
//!     schema::prepare(&mut admin, OnStart::Migrate, &[&q]).await?;
//!
//!     // a group's messages run one at a time, in the order sent
//!     q.send(&admin, &json!({ "order": 7 }), "order:7").await?;
//!
//!     // four workers, each on its own connection, until `stop` turns true
//!     let (stop_tx, stop) = tokio::sync::watch::channel(false);
//!     let mut workers = Vec::new();
//!     for _ in 0..4 {
//!         let (mut c, connection) = tokio_postgres::connect(&url, NoTls).await?;
//!         tokio::spawn(connection);
//!         let (q, stop) = (q.clone(), stop.clone());
//!         workers.push(tokio::spawn(async move {
//!             worker::run(&mut c, &q, &Ship, &Config::default(), stop).await
//!         }));
//!     }
//!     tokio::signal::ctrl_c().await?;
//!     stop_tx.send(true)?;
//!     for w in workers {
//!         w.await??;
//!     }
//!     Ok(())
//! }
//! ```
#![warn(missing_docs)]
pub mod queue;
pub mod schema;
mod transient;
pub mod tsq;
pub mod worker;

pub use transient::is_transient;

/// The README's example, compiled as a doctest.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
