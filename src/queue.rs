//! A pgmq queue with FIFO groups: a group's messages run one at a time, in the order sent.
use serde_json::{Value, json};
use std::fmt;
use tokio_postgres::GenericClient;

/// The header that names a message's FIFO group (pgmq's own).
pub const GROUP_HEADER: &str = "x-pgmq-group";

/// The header in which an operator's retry records the read count it started from, so the
/// message's attempts count afresh while its read count, the lease, never repeats.
pub const BASE_HEADER: &str = "x-reliable-base";

/// A message's group as pgmq's `read_grouped_head` keys it: [`GROUP_HEADER`], or pgmq's
/// default group for a message without one. [`Queue::fifo_index`] is on this expression.
const GROUP_KEY: &str = "(COALESCE(headers->>'x-pgmq-group', '_default_fifo_group'))";

/// How far [`Queue::read`] looks for a group's head: the messages whose ids are within this
/// many of the oldest visible message's, so at most this many. Past it, the search is
/// pgmq's `read_grouped_head`.
pub const READ_WALK: i64 = 1000;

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

/// [`Queue::read`]'s statements, prepared on one connection by [`Queue::prepare_read`].
#[derive(Debug, Clone)]
pub struct ReadStatement {
    first: tokio_postgres::Statement,
    walk: tokio_postgres::Statement,
}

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

    /// The index [`Queue::read`] finds each group's head with: the group, then the message id.
    /// Its prefix is not one pgmq uses (`q_`, `a_`), so it never takes another queue's name.
    pub fn fifo_index(&self) -> String {
        format!("rc_fifo_{}", self.name)
    }

    fn create_index_sql(&self) -> String {
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} ({GROUP_KEY}, msg_id);\n",
            self.fifo_index(),
            self.table()
        )
    }

    /// Whether the queue's [`Queue::fifo_index`] exists on its table and is valid (one a
    /// failed `CREATE INDEX CONCURRENTLY` left behind is not).
    pub async fn has_fifo_index(
        &self,
        c: &impl GenericClient,
    ) -> Result<bool, tokio_postgres::Error> {
        let row = c
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_index i \
                 WHERE i.indexrelid = to_regclass($1) AND i.indrelid = to_regclass($2) \
                   AND i.indisvalid)",
                &[&format!("pgmq.{}", self.fifo_index()), &self.table()],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Whether an index named [`Queue::fifo_index`] exists, valid or not.
    pub(crate) async fn fifo_index_exists(
        &self,
        c: &impl GenericClient,
    ) -> Result<bool, tokio_postgres::Error> {
        let row = c
            .query_one(
                "SELECT to_regclass($1) IS NOT NULL",
                &[&format!("pgmq.{}", self.fifo_index())],
            )
            .await?;
        Ok(row.get(0))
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

    /// Create the queue and its [`Queue::fifo_index`] if they do not exist. A complete queue is
    /// left alone, so a role that may only use the queue (not create tables in schema `pgmq`)
    /// can call it too; a queue made before the index (reliable-command 0.1) gets the index,
    /// which needs the table's owner.
    ///
    /// Several processes may call it at once: the work is done under an advisory lock on the
    /// queue's name, so one of them creates and the others find it done. Call it on a client,
    /// not in a transaction: an error there would abort the transaction and leave the lock
    /// held until the connection closes. Creating the index locks the queue's table against
    /// writes while the index is built; on a busy queue, a DBA can build it first with
    /// `CREATE INDEX CONCURRENTLY` (see [`Queue::create_sql`]). An invalid index (a
    /// `CREATE INDEX CONCURRENTLY` that failed, or is still running) is left as it is:
    /// [`crate::schema::check`] reports it, with how to replace it.
    pub async fn ensure(&self, c: &impl GenericClient) -> Result<(), tokio_postgres::Error> {
        if self.exists(c).await? && self.has_fifo_index(c).await? {
            return Ok(());
        }
        let key = format!("reliable-command queue {}", self.name);
        c.execute("SELECT pg_advisory_lock(hashtext($1))", &[&key])
            .await?;
        let made = self.create_missing(c).await;
        let unlocked = c
            .execute("SELECT pg_advisory_unlock(hashtext($1))", &[&key])
            .await;
        made?;
        unlocked.map(|_| ())
    }

    /// [`Queue::ensure`]'s work, under its lock. A queue or index made at the same moment by
    /// something that does not take the lock (an older version, a DBA) is a lost race, not an
    /// error.
    async fn create_missing(&self, c: &impl GenericClient) -> Result<(), tokio_postgres::Error> {
        if !self.exists(c).await? {
            let made = c
                .execute("SELECT pgmq.create($1::text)", &[&self.name])
                .await;
            if let Err(e) = made {
                if !(lost_create_race(&e) && self.exists(c).await?) {
                    return Err(e);
                }
            }
        }
        // an invalid index is a DBA's CREATE INDEX CONCURRENTLY, failed or still running: it
        // is left to them (schema::check says how to replace it)
        if self.fifo_index_exists(c).await? {
            return Ok(());
        }
        let made = c.batch_execute(&self.create_index_sql()).await;
        if let Err(e) = made {
            if !(lost_create_race(&e) && self.has_fifo_index(c).await?) {
                return Err(e);
            }
        }
        Ok(())
    }

    /// The SQL that creates the queue and its [`Queue::fifo_index`], for a DBA. On a queue
    /// that is already busy, build the index with `CREATE INDEX CONCURRENTLY` instead (outside
    /// a transaction), so writes go on while it is built.
    pub fn create_sql(&self) -> String {
        format!(
            "SELECT pgmq.create('{}');\n{}",
            self.name,
            self.create_index_sql()
        )
    }

    /// The SQL [`Queue::read`] runs first (`$1` is the seconds to hide the message for), for a
    /// DBA's `EXPLAIN`. It takes the oldest visible message that is the oldest of its group,
    /// as pgmq's `read_grouped_head` does, but walking the primary key from the oldest visible
    /// message and stopping at the first head, each checked through [`Queue::fifo_index`],
    /// instead of grouping the whole table. The walk goes at most [`READ_WALK`] ids.
    ///
    /// It returns the message read, with `true` first; or, when it read none but visible
    /// messages lie past the walk, one row whose first column is `false` (pgmq's read may
    /// still find a head there); or no row when there is nothing to read.
    pub fn read_sql(&self) -> String {
        format!(
            "WITH lo AS MATERIALIZED (
                SELECT msg_id FROM {t}
                 WHERE vt <= clock_timestamp()
                 ORDER BY msg_id
                 LIMIT 1),
             head AS (
                SELECT q.msg_id FROM {t} q
                 WHERE q.msg_id >= (SELECT msg_id FROM lo)
                   AND q.msg_id < (SELECT msg_id FROM lo) + {READ_WALK}
                   AND q.vt <= clock_timestamp()
                   AND NOT EXISTS (SELECT 1 FROM {t} o
                                    WHERE {o_key} = {q_key} AND o.msg_id < q.msg_id)
                 ORDER BY q.msg_id
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED),
             got AS (
                UPDATE {t} m
                   SET vt = clock_timestamp() + make_interval(secs => $1::integer),
                       read_ct = m.read_ct + 1,
                       last_read_at = clock_timestamp()
                  FROM head
                 WHERE m.msg_id = head.msg_id
                RETURNING m.msg_id, m.read_ct,
                          m.read_ct - coalesce((m.headers->>'{BASE_HEADER}')::integer, 0) AS attempt,
                          m.message, m.headers->>'{GROUP_HEADER}' AS grp)
             SELECT true, msg_id, read_ct, attempt, message, grp FROM got
             UNION ALL
             SELECT false, NULL::bigint, NULL::integer, NULL::integer, NULL::jsonb, NULL::text
              WHERE NOT EXISTS (SELECT 1 FROM got)
                AND (SELECT msg_id FROM {t}
                      WHERE msg_id >= (SELECT msg_id FROM lo) + {READ_WALK}
                        AND vt <= clock_timestamp()
                      ORDER BY msg_id
                      LIMIT 1) IS NOT NULL",
            t = self.table(),
            o_key = GROUP_KEY.replace("headers", "o.headers"),
            q_key = GROUP_KEY.replace("headers", "q.headers"),
        )
    }

    /// The SQL [`Queue::read`] runs second, when [`Queue::read_sql`] found no head within its
    /// walk but visible messages lie past it (a parked or retrying head with messages behind
    /// it, whose ids the finished messages since have spread): among the [`READ_WALK`] oldest
    /// visible messages, it probes each group's first. It returns as [`Queue::read_sql`] does,
    /// `false` meaning it saw [`READ_WALK`] messages and no head, so pgmq's read may still
    /// find one further on.
    pub fn walk_sql(&self) -> String {
        format!(
            "WITH walk AS MATERIALIZED (
                SELECT msg_id, {key} AS grp FROM {t}
                 WHERE vt <= clock_timestamp()
                 ORDER BY msg_id
                 LIMIT {READ_WALK}),
             firsts AS (SELECT min(msg_id) AS msg_id FROM walk GROUP BY grp),
             head AS (
                SELECT q.msg_id FROM {t} q
                 WHERE q.msg_id IN (SELECT msg_id FROM firsts)
                   AND q.vt <= clock_timestamp()
                   AND NOT EXISTS (SELECT 1 FROM {t} o
                                    WHERE {o_key} = {q_key} AND o.msg_id < q.msg_id)
                 ORDER BY q.msg_id
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED),
             got AS (
                UPDATE {t} m
                   SET vt = clock_timestamp() + make_interval(secs => $1::integer),
                       read_ct = m.read_ct + 1,
                       last_read_at = clock_timestamp()
                  FROM head
                 WHERE m.msg_id = head.msg_id
                RETURNING m.msg_id, m.read_ct,
                          m.read_ct - coalesce((m.headers->>'{BASE_HEADER}')::integer, 0) AS attempt,
                          m.message, m.headers->>'{GROUP_HEADER}' AS grp)
             SELECT true, msg_id, read_ct, attempt, message, grp FROM got
             UNION ALL
             SELECT false, NULL::bigint, NULL::integer, NULL::integer, NULL::jsonb, NULL::text
              WHERE NOT EXISTS (SELECT 1 FROM got)
                AND (SELECT count(*) FROM walk) = {READ_WALK}",
            t = self.table(),
            key = GROUP_KEY,
            o_key = GROUP_KEY.replace("headers", "o.headers"),
            q_key = GROUP_KEY.replace("headers", "q.headers"),
        )
    }

    /// [`Queue::read_sql`] prepared on `c`'s connection, for [`Queue::read_prepared`]: a worker
    /// that prepares it once saves planning it on every read.
    pub async fn prepare_read(
        &self,
        c: &impl GenericClient,
    ) -> Result<ReadStatement, tokio_postgres::Error> {
        Ok(ReadStatement {
            first: c.prepare(&self.read_sql()).await?,
            walk: c.prepare(&self.walk_sql()).await?,
        })
    }

    /// [`Queue::read`] with the statement [`Queue::prepare_read`] prepared on the same
    /// connection.
    pub async fn read_prepared(
        &self,
        c: &impl GenericClient,
        read: &ReadStatement,
        vt_secs: i32,
    ) -> Result<Option<Message>, tokio_postgres::Error> {
        let row = c.query_opt(&read.first, &[&vt_secs]).await?;
        self.finish_read(c, row, vt_secs, Some(&read.walk)).await
    }

    /// The first read's row: the message; or, when its walk left messages unseen,
    /// [`Queue::walk_sql`]'s (prepared as `walk`, if given); or, when that saw
    /// [`READ_WALK`] messages and no head, pgmq's read.
    async fn finish_read(
        &self,
        c: &impl GenericClient,
        row: Option<tokio_postgres::Row>,
        vt_secs: i32,
        walk: Option<&tokio_postgres::Statement>,
    ) -> Result<Option<Message>, tokio_postgres::Error> {
        let row = match row {
            None => return Ok(None),
            Some(r) if r.get::<_, bool>(0) => Some(r),
            Some(_) => match walk {
                Some(w) => c.query_opt(w, &[&vt_secs]).await?,
                None => c.query_opt(&self.walk_sql(), &[&vt_secs]).await?,
            },
        };
        let row = match row {
            None => return Ok(None),
            Some(r) if r.get::<_, bool>(0) => Some(r),
            Some(_) => {
                c.query_opt(
                    &format!(
                        "SELECT true, msg_id, read_ct,
                                read_ct - coalesce((headers->>'{BASE_HEADER}')::integer, 0),
                                message, headers->>'{GROUP_HEADER}'
                           FROM pgmq.read_grouped_head($1::text, $2::integer, 1)"
                    ),
                    &[&self.name, &vt_secs],
                )
                .await?
            }
        };
        Ok(row.map(|r| Message {
            msg_id: r.get(1),
            read_ct: r.get(2),
            attempt: r.get(3),
            body: r.get(4),
            fifo_group: r.get(5),
        }))
    }

    /// Queue `body` at the end of `fifo_group`. Returns the message id.
    ///
    /// `c` may be a transaction, so the command is queued only if the work that asks for it
    /// commits:
    ///
    /// ```rust,no_run
    /// # use reliable_command::queue::Queue;
    /// # use serde_json::json;
    /// # async fn f(c: &mut tokio_postgres::Client) -> Result<(), Box<dyn std::error::Error>> {
    /// let q = Queue::new("orders")?;
    /// let tx = c.transaction().await?;
    /// tx.execute("INSERT INTO orders (id) VALUES ($1)", &[&7_i64]).await?;
    /// q.send(&tx, &json!({ "order": 7, "action": "ship" }), "order:7").await?;
    /// tx.commit().await?;
    /// # Ok(()) }
    /// ```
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
    ///
    /// [`crate::worker`] does this for you; by hand, a read is followed by [`Queue::delete`]
    /// once the work is done, or [`Queue::hide`] to try again later:
    ///
    /// ```rust,no_run
    /// # use reliable_command::queue::Queue;
    /// # async fn f(c: &tokio_postgres::Client, q: &Queue) -> Result<(), tokio_postgres::Error> {
    /// if let Some(m) = q.read(c, 30).await? {
    ///     println!("{} (group {:?}, attempt {})", m.body, m.fifo_group, m.attempt);
    ///     // ... do the work ...
    ///     if !q.delete(c, &m).await? {
    ///         // our 30 s lease expired and another reader has the message now
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// When no head lies within [`READ_WALK`] ids of the oldest visible message and visible
    /// messages lie past that, the read probes each group's first among the [`READ_WALK`]
    /// oldest visible messages ([`Queue::walk_sql`]); when none of those is a head either (a
    /// long backlog behind a parked or running head, say), the read is pgmq's
    /// `read_grouped_head`, which costs what grouping the whole queue costs.
    pub async fn read(
        &self,
        c: &impl GenericClient,
        vt_secs: i32,
    ) -> Result<Option<Message>, tokio_postgres::Error> {
        let row = c.query_opt(&self.read_sql(), &[&vt_secs]).await?;
        self.finish_read(c, row, vt_secs, None).await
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

/// Whether `e` is what a `CREATE ... IF NOT EXISTS` raises when another session created the
/// same table or index at the same moment.
fn lost_create_race(e: &tokio_postgres::Error) -> bool {
    use tokio_postgres::error::SqlState;
    e.code()
        .is_some_and(|c| *c == SqlState::UNIQUE_VIOLATION || *c == SqlState::DUPLICATE_TABLE)
}
