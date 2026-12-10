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
