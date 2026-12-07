//! A pgmq queue with FIFO groups: a group's messages run one at a time, in the order sent.
use serde_json::{Value, json};
use std::fmt;
use tokio_postgres::GenericClient;

/// The header that names a message's FIFO group (pgmq's own).
pub const GROUP_HEADER: &str = "x-pgmq-group";

/// The header in which an operator's retry records the read count it started from, so the
/// message's attempts count afresh while its read count, the lease, never repeats.
pub const BASE_HEADER: &str = "x-reliable-base";

/// A pgmq queue, by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Queue {
    name: String,
}

/// A queue name that pgmq would not accept, or that is unsafe in SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidName(
    /// The name given.
    pub String,
);

impl fmt::Display for InvalidName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid queue name {:?}: use 1 to 47 of a-z, 0-9 and _, starting with a letter",
            self.0
        )
    }
}

impl std::error::Error for InvalidName {}

/// A message read from a queue. Its `read_ct` is the lease: the writes that follow a read
/// ([`Queue::delete`], [`Queue::hide`], [`crate::tsq::put`]) apply only while the message's
/// read count is still this one, so a worker whose lease expired changes nothing. The read
/// count only ever grows, an operator's retry included, so a lease is never valid twice.
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    /// pgmq's id for the message.
    pub msg_id: i64,
    /// How many times it has been read, this read included: the lease.
    pub read_ct: i32,
    /// The attempt number: reads since the message was sent, or since an operator last
    /// retried it.
    pub attempt: i32,
    /// What was sent.
    pub body: Value,
    /// The FIFO group it belongs to.
    pub fifo_group: Option<String>,
}

impl Queue {
    /// A queue name: 1 to 47 characters of `a-z`, `0-9` and `_`, starting with a letter. The
    /// name becomes part of pgmq's table names (`pgmq.q_<name>`), so nothing else is allowed.
    pub fn new(name: &str) -> Result<Queue, InvalidName> {
        let ok = (1..=47).contains(&name.len())
            && name.starts_with(|c: char| c.is_ascii_lowercase())
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if ok {
            Ok(Queue { name: name.into() })
        } else {
            Err(InvalidName(name.into()))
        }
    }

    /// The queue's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// pgmq's table for the queue's messages.
    pub(crate) fn table(&self) -> String {
        format!("pgmq.q_{}", self.name)
    }

    /// Whether the queue exists.
    pub async fn exists(&self, c: &impl GenericClient) -> Result<bool, tokio_postgres::Error> {
        let row = c
            .query_opt(
                "SELECT 1 FROM pgmq.meta WHERE queue_name = $1",
                &[&self.name],
            )
            .await?;
        Ok(row.is_some())
    }

    /// Create the queue if it does not exist. An existing queue is left alone, so a role that
    /// may only use the queue (not create tables in schema `pgmq`) can call it too.
    pub async fn ensure(&self, c: &impl GenericClient) -> Result<(), tokio_postgres::Error> {
        if !self.exists(c).await? {
            c.execute("SELECT pgmq.create($1::text)", &[&self.name])
                .await?;
        }
        Ok(())
    }

    /// The SQL that creates the queue, for a DBA.
    pub fn create_sql(&self) -> String {
        format!("SELECT pgmq.create('{}');\n", self.name)
    }

    /// Queue `body` at the end of `fifo_group`. Returns the message id.
    pub async fn send(
        &self,
        c: &impl GenericClient,
        body: &Value,
        fifo_group: &str,
    ) -> Result<i64, tokio_postgres::Error> {
        let headers = json!({ GROUP_HEADER: fifo_group });
        let row = c
            .query_one(
                "SELECT * FROM pgmq.send($1::text, $2::jsonb, $3::jsonb)",
                &[&self.name, body, &headers],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Read the head message of one FIFO group, hidden from other readers for `vt_secs`. A
    /// group whose head is hidden (running, waiting to be retried, or parked in the TSQ) is
    /// skipped, so a group's messages never run out of order or two at a time.
    pub async fn read(
        &self,
        c: &impl GenericClient,
        vt_secs: i32,
    ) -> Result<Option<Message>, tokio_postgres::Error> {
        let row = c
            .query_opt(
                "SELECT msg_id, read_ct,
                        read_ct - coalesce((headers->>'x-reliable-base')::integer, 0),
                        message, headers->>'x-pgmq-group'
                 FROM pgmq.read_grouped_head($1::text, $2::integer, 1)",
                &[&self.name, &vt_secs],
            )
            .await?;
        Ok(row.map(|r| Message {
            msg_id: r.get(0),
            read_ct: r.get(1),
            attempt: r.get(2),
            body: r.get(3),
            fifo_group: r.get(4),
        }))
    }

    /// Delete a finished message, if `m`'s lease still holds; the next message of its group is
    /// then the head. Returns whether it was deleted.
    pub async fn delete(
        &self,
        c: &impl GenericClient,
        m: &Message,
    ) -> Result<bool, tokio_postgres::Error> {
        let sql = format!(
            "DELETE FROM {} WHERE msg_id = $1 AND read_ct = $2",
            self.table()
        );
        Ok(c.execute(&sql, &[&m.msg_id, &m.read_ct]).await? == 1)
    }

    /// Hide a message for `secs` from now, if `m`'s lease still holds: its retry waits that
    /// long, and so does its group. Returns whether it was hidden.
    pub async fn hide(
        &self,
        c: &impl GenericClient,
        m: &Message,
        secs: i32,
    ) -> Result<bool, tokio_postgres::Error> {
        let sql = format!(
            "UPDATE {} SET vt = clock_timestamp() + make_interval(secs => $3)
             WHERE msg_id = $1 AND read_ct = $2",
            self.table()
        );
        Ok(c.execute(&sql, &[&m.msg_id, &m.read_ct, &f64::from(secs)])
            .await?
            == 1)
    }
}
