//! The troubleshooting queue (TSQ): messages that cannot complete, kept for an operator.
//!
//! A parked message stays in its queue, hidden for good, so its FIFO group's later messages
//! wait behind it: order is kept. An operator retries it (visible again, with fresh attempts;
//! its read count goes on growing, so no earlier worker's lease comes back to life) or cancels
//! it (the handler records what that means, and the message is deleted).
//!
//! An operator's tools, in a few lines:
//!
//! ```rust,no_run
//! # use reliable_command::worker::{Failure, Handler};
//! # struct Ship;
//! # impl Handler for Ship {
//! #     async fn handle(&self, _: &mut tokio_postgres::Client, _: &serde_json::Value) -> Result<(), Failure> { Ok(()) }
//! # }
//! use reliable_command::{queue::Queue, tsq};
//!
//! # async fn f(c: &mut tokio_postgres::Client) -> Result<(), Box<dyn std::error::Error>> {
//! let q = Queue::new("orders")?;
//! for item in tsq::list(&*c, &q).await? {
//!     println!("{} {:?}: {} ({} attempts)", item.id, item.fifo_group, item.reason, item.attempts);
//! }
//! // the cause is fixed: run entry 42 again, still at the head of its group
//! tsq::retry(c, &q, 42).await?;
//! // or give up on entry 43: `Ship::cancelled` records that, and its group goes on
//! tsq::cancel(c, &q, 43, "the customer cancelled the order", &Ship).await?;
//! # Ok(()) }
//! ```
use crate::queue::{Message, Queue};
use crate::worker::Handler;
use serde::Serialize;
use serde_json::Value;
use std::fmt;
use tokio_postgres::{Client, GenericClient};

/// An open TSQ entry.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Item {
    /// The entry's id, for [`retry`] and [`cancel`].
    pub id: i64,
    /// The queue the message is parked in.
    pub queue: String,
    /// The parked message's id.
    pub msg_id: i64,
    /// The group that waits for this entry.
    pub fifo_group: Option<String>,
    /// The parked message's body.
    pub message: Value,
    /// Why it was parked.
    pub reason: String,
    /// Its attempts when it was parked.
    pub attempts: i32,
    /// When it was parked, RFC 3339 in UTC.
    pub failed_at: String,
}

/// Why a cancel did not happen.
#[derive(Debug)]
pub enum CancelError {
    /// A database error; nothing changed.
    Db(tokio_postgres::Error),
    /// The handler refused; nothing changed.
    Handler(String),
}

impl fmt::Display for CancelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CancelError::Db(e) => write!(f, "database: {e}"),
            CancelError::Handler(m) => write!(f, "handler: {m}"),
        }
    }
}

impl std::error::Error for CancelError {}

impl From<tokio_postgres::Error> for CancelError {
    fn from(e: tokio_postgres::Error) -> Self {
        CancelError::Db(e)
    }
}

/// Park `m` and record why, if its lease still holds. Returns the entry's id, or `None` if
/// another worker read the message since (then nothing changes).
pub async fn put(
    c: &mut Client,
    q: &Queue,
    m: &Message,
    reason: &str,
) -> Result<Option<i64>, tokio_postgres::Error> {
    let tx = c.transaction().await?;
    let park = format!(
        "UPDATE {} SET vt = 'infinity' WHERE msg_id = $1 AND read_ct = $2",
        q.table()
    );
    if tx.execute(&park, &[&m.msg_id, &m.read_ct]).await? == 0 {
        return Ok(None);
    }
    let row = tx
        .query_one(
            "INSERT INTO reliable.tsq (queue, msg_id, fifo_group, message, reason, attempts)
             VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
            &[
                &q.name(),
                &m.msg_id,
                &m.fifo_group,
                &m.body,
                &reason,
                &m.attempt,
            ],
        )
        .await?;
    tx.commit().await?;
    Ok(Some(row.get(0)))
}

/// The open entries of queue `q`, oldest first.
pub async fn list(c: &impl GenericClient, q: &Queue) -> Result<Vec<Item>, tokio_postgres::Error> {
    let rows = c
        .query(
            "SELECT id, queue, msg_id, fifo_group, message, reason, attempts,
                    to_char(failed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
             FROM reliable.tsq WHERE queue = $1 AND resolution IS NULL ORDER BY id",
            &[&q.name()],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| Item {
            id: r.get(0),
            queue: r.get(1),
            msg_id: r.get(2),
            fifo_group: r.get(3),
            message: r.get(4),
            reason: r.get(5),
            attempts: r.get(6),
            failed_at: r.get(7),
        })
        .collect())
}

/// Lock open entry `id` of queue `q`; its message id and body.
async fn open_entry(
    tx: &impl GenericClient,
    q: &Queue,
    id: i64,
) -> Result<Option<(i64, Value)>, tokio_postgres::Error> {
    let row = tx
        .query_opt(
            "SELECT msg_id, message FROM reliable.tsq
             WHERE id = $1 AND queue = $2 AND resolution IS NULL FOR UPDATE",
            &[&id, &q.name()],
        )
        .await?;
    Ok(row.map(|r| (r.get(0), r.get(1))))
}

async fn close(
    tx: &impl GenericClient,
    id: i64,
    resolution: &str,
    note: Option<&str>,
) -> Result<(), tokio_postgres::Error> {
    tx.execute(
        "UPDATE reliable.tsq SET resolution = $2, resolved_at = clock_timestamp(), note = $3
         WHERE id = $1",
        &[&id, &resolution, &note],
    )
    .await?;
    Ok(())
}

/// Make open entry `id`'s message visible again, with fresh attempts, still at the head of its
/// group, and close the entry. Returns whether there was such an open entry with its message
/// parked.
pub async fn retry(c: &mut Client, q: &Queue, id: i64) -> Result<bool, tokio_postgres::Error> {
    let tx = c.transaction().await?;
    let Some((msg_id, _)) = open_entry(&tx, q, id).await? else {
        return Ok(false);
    };
    // the read count stays (a lease is never valid twice); the attempts count from here
    let wake = format!(
        "UPDATE {} SET vt = clock_timestamp(),
                headers = coalesce(headers, '{{}}') || jsonb_build_object('x-reliable-base', read_ct)
         WHERE msg_id = $1 AND vt = 'infinity'",
        q.table()
    );
    if tx.execute(&wake, &[&msg_id]).await? == 0 {
        return Ok(false);
    }
    close(&tx, id, "retried", None).await?;
    tx.commit().await?;
    Ok(true)
}

/// Cancel open entry `id`: the handler records what that means, the message is deleted (its
/// group goes on) and the entry is closed, all in one transaction. Returns whether there was
/// such an open entry with its message parked.
pub async fn cancel(
    c: &mut Client,
    q: &Queue,
    id: i64,
    note: &str,
    h: &impl Handler,
) -> Result<bool, CancelError> {
    let tx = c.transaction().await?;
    let Some((msg_id, body)) = open_entry(&tx, q, id).await? else {
        return Ok(false);
    };
    let delete = format!(
        "DELETE FROM {} WHERE msg_id = $1 AND vt = 'infinity'",
        q.table()
    );
    if tx.execute(&delete, &[&msg_id]).await? == 0 {
        return Ok(false);
    }
    h.cancelled(&tx, &body)
        .await
        .map_err(CancelError::Handler)?;
    close(&tx, id, "cancelled", Some(note)).await?;
    tx.commit().await?;
    Ok(true)
}
