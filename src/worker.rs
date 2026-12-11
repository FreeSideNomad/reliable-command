//! Workers: read one message at a time, run it through a [`Handler`], and dispose of it.
use crate::queue::{Message, Queue, ReadStatement};
use crate::tsq;
use serde_json::Value;
use std::future::Future;
use std::time::Duration;
use tokio::sync::watch;
use tokio_postgres::{Client, Transaction};

/// Why a handler could not finish a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// May succeed later (see [`crate::is_transient`]): retried after a backoff, then parked
    /// in the TSQ when the attempts are used up.
    Transient(String),
    /// Will fail again: parked in the TSQ at once.
    Permanent(String),
}

/// Runs messages. It must be idempotent: a message can run more than once.
///
/// It must also finish within [`Config::visibility_secs`]: after that, another worker reads
/// the message, and a message read more than [`Config::max_attempts`] times without
/// finishing is parked. [`run`] sets the connection's `statement_timeout` to
/// [`Config::statement_timeout_secs`], so a statement that waits on a lock fails (SQLSTATE
/// 57014, transient) instead of outliving its lease.
///
/// A handler that does its work in one transaction, and records a cancellation as an event:
///
/// ```rust,no_run
/// use reliable_command::worker::{Failure, Handler};
/// use serde_json::Value;
/// use tokio_postgres::{Client, Transaction};
///
/// struct Ship;
///
/// impl Handler for Ship {
///     async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
///         let order = body["order"].as_i64();
///         let retry = |e: tokio_postgres::Error| Failure::Transient(e.to_string());
///         let tx = c.transaction().await.map_err(retry)?;
///         tx.execute("UPDATE orders SET shipped = true WHERE id = $1 AND NOT shipped", &[&order])
///             .await
///             .map_err(retry)?;
///         tx.execute("INSERT INTO order_events (order_id, event) VALUES ($1, 'shipped')", &[&order])
///             .await
///             .map_err(retry)?;
///         tx.commit().await.map_err(retry)
///     }
///
///     async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
///         let order = body["order"].as_i64();
///         tx.execute("INSERT INTO order_events (order_id, event) VALUES ($1, 'not shipped')", &[&order])
///             .await
///             .map_err(|e| e.to_string())?;
///         Ok(())
///     }
/// }
/// ```
pub trait Handler: Send + Sync {
    /// Run one message. `Ok` deletes it, so it should commit its own work before returning.
    fn handle(
        &self,
        c: &mut Client,
        body: &Value,
    ) -> impl Future<Output = Result<(), Failure>> + Send;

    /// An operator cancelled the parked message: record what that means (an event, say) in
    /// `tx`, which also deletes the message and closes the TSQ entry. `Err` cancels nothing.
    fn cancelled(
        &self,
        tx: &Transaction<'_>,
        body: &Value,
    ) -> impl Future<Output = Result<(), String>> + Send {
        let _ = (tx, body);
        async { Ok(()) }
    }
}

/// How workers run.
///
/// ```
/// use reliable_command::worker::Config;
///
/// // slower handlers: a longer lease, and more attempts before parking
/// let cfg = Config {
///     visibility_secs: 120,
///     statement_timeout_secs: 90,
///     max_attempts: 5,
///     ..Config::default()
/// };
/// assert_eq!(cfg.backoff(1), 10);
/// assert_eq!(cfg.backoff(4), 300); // the last wait repeats
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// How long a read message stays hidden from other workers while it runs. A handler that
    /// runs longer may run twice at once; that is safe because handlers are idempotent.
    pub visibility_secs: i32,
    /// Attempts before a transient failure is parked. A message read more often than this
    /// without finishing (its worker crashed, or its lease expired) is parked unread.
    pub max_attempts: i32,
    /// The `statement_timeout` [`run`] sets on its connection: below `visibility_secs`, so a
    /// statement stuck on a lock fails while the worker still holds its lease.
    pub statement_timeout_secs: i32,
    /// The wait before each retry: after attempt 1, after attempt 2, ... the last repeats.
    pub backoff_secs: Vec<i32>,
    /// How long an idle worker waits before reading again.
    pub idle: Duration,
}

impl Default for Config {
    /// 30 s visibility, 3 attempts, backoff 10 s then 60 s (300 s if attempts are raised):
    /// the defaults of jrcmd, the Java command bus this crate follows. Statements time out
    /// after 20 s.
    fn default() -> Self {
        Config {
            visibility_secs: 30,
            max_attempts: 3,
            statement_timeout_secs: 20,
            backoff_secs: vec![10, 60, 300],
            idle: Duration::from_millis(100),
        }
    }
}

impl Config {
    /// The wait after failed attempt `attempt` (1 for the first).
    pub fn backoff(&self, attempt: i32) -> i32 {
        let i = usize::try_from(attempt - 1).unwrap_or(0);
        self.backoff_secs
            .get(i)
            .or(self.backoff_secs.last())
            .copied()
            .unwrap_or(30)
    }
}

/// What happens to a message after an attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Disposition {
    /// Finished: deleted.
    Done,
    /// Try again after `secs`; the group's later messages wait.
    Retry {
        /// How long the message stays hidden.
        secs: i32,
    },
    /// Parked in the TSQ; the group's later messages wait for an operator.
    Troubleshoot {
        /// Why, for the operator.
        reason: String,
    },
}

/// The disposition of attempt `attempt` (1 for the first).
pub fn disposition(cfg: &Config, result: &Result<(), Failure>, attempt: i32) -> Disposition {
    match result {
        Ok(()) => Disposition::Done,
        Err(Failure::Transient(_)) if attempt < cfg.max_attempts => Disposition::Retry {
            secs: cfg.backoff(attempt),
        },
        Err(Failure::Transient(e)) => Disposition::Troubleshoot {
            reason: format!("{e} (after {attempt} attempts)"),
        },
        Err(Failure::Permanent(e)) => Disposition::Troubleshoot { reason: e.clone() },
    }
}

/// Read one message and run it. Returns whether there was one.
pub async fn run_once(
    c: &mut Client,
    q: &Queue,
    h: &impl Handler,
    cfg: &Config,
) -> Result<bool, tokio_postgres::Error> {
    let m = q.read(&*c, cfg.visibility_secs).await?;
    run_read(c, q, h, cfg, m).await
}

/// [`run_once`], reading with `read`, which [`Queue::prepare_read`] prepared on `c`: the read
/// is not planned again on every call.
pub async fn run_once_with(
    c: &mut Client,
    q: &Queue,
    h: &impl Handler,
    cfg: &Config,
    read: &ReadStatement,
) -> Result<bool, tokio_postgres::Error> {
    let m = q.read_prepared(&*c, read, cfg.visibility_secs).await?;
    run_read(c, q, h, cfg, m).await
}

async fn run_read(
    c: &mut Client,
    q: &Queue,
    h: &impl Handler,
    cfg: &Config,
    m: Option<Message>,
) -> Result<bool, tokio_postgres::Error> {
    let Some(m) = m else {
        return Ok(false);
    };
    let disposition = if m.attempt > cfg.max_attempts {
        Disposition::Troubleshoot {
            reason: format!(
                "read {} times without finishing: its worker stopped, or its lease expired",
                m.attempt
            ),
        }
    } else {
        let result = h.handle(c, &m.body).await;
        if let Err(e) = &result {
            tracing::warn!(
                queue = q.name(),
                msg_id = m.msg_id,
                "attempt {} failed: {e:?}",
                m.attempt
            );
        }
        disposition(cfg, &result, m.attempt)
    };
    let held = match disposition {
        Disposition::Done => q.delete(&*c, &m).await?,
        Disposition::Retry { secs } => q.hide(&*c, &m, secs).await?,
        Disposition::Troubleshoot { reason } => {
            let parked = tsq::put(c, q, &m, &reason).await?;
            if parked.is_some() {
                tracing::error!(
                    queue = q.name(),
                    msg_id = m.msg_id,
                    "parked in the TSQ: {reason}"
                );
            }
            parked.is_some()
        }
    };
    if !held {
        lease_lost(q, &m);
    }
    Ok(true)
}

fn lease_lost(q: &Queue, m: &Message) {
    tracing::warn!(
        queue = q.name(),
        msg_id = m.msg_id,
        read_ct = m.read_ct,
        "lease lost: another worker read the message since; left to it"
    );
}

/// Run until `stop` turns true or its sender is dropped. It first sets the connection's
/// `statement_timeout` (see [`Handler`]). On a database error it returns the error: run it
/// under a supervisor that restarts it on a fresh connection.
pub async fn run(
    c: &mut Client,
    q: &Queue,
    h: &impl Handler,
    cfg: &Config,
    mut stop: watch::Receiver<bool>,
) -> Result<(), tokio_postgres::Error> {
    c.batch_execute(&format!(
        "SET statement_timeout = '{}s'",
        cfg.statement_timeout_secs
    ))
    .await?;
    let read = q.prepare_read(&*c).await?;
    while !*stop.borrow() {
        if !run_once_with(c, q, h, cfg, &read).await? {
            tokio::select! {
                _ = tokio::time::sleep(cfg.idle) => {}
                changed = stop.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
            }
        }
    }
    Ok(())
}
