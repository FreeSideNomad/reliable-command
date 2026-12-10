//! The crate's own tables, in schema `reliable`, as numbered SQL migrations.
//!
//! - [`check`] validates on start, reading only: pgmq is there, every migration this version
//!   needs is applied, none was changed after it was applied, and the role may use the
//!   crate's table and the given queues.
//! - [`migrate`] applies what is missing, if the role may; otherwise it changes nothing and
//!   says which privilege is missing.
//! - [`sql`] prints the same migrations as one script, for a DBA or a deploy pipeline.
//!
//! An application whose role may not change the schema validates on start, and tells the DBA
//! what to apply:
//!
//! ```rust,no_run
//! use reliable_command::queue::Queue;
//! use reliable_command::schema::{self, OnStart, SchemaError};
//!
//! # async fn f(c: &mut tokio_postgres::Client) -> Result<(), Box<dyn std::error::Error>> {
//! let q = Queue::new("orders")?;
//! match schema::prepare(c, OnStart::Validate, &[&q]).await {
//!     Ok(status) => println!("schema ready: {status:?}"),
//!     Err(SchemaError::Behind { applied, .. }) => {
//!         eprintln!("apply with psql:\n{}", schema::sql(applied));
//!         return Err("schema behind".into());
//!     }
//!     Err(e @ (SchemaError::QueueMissing { .. } | SchemaError::QueueIndexMissing { .. })) => {
//!         eprintln!("{e}; or apply with psql:\n{}", q.create_sql());
//!         return Err(e.into());
//!     }
//!     Err(e) => return Err(e.into()),
//! }
//! # Ok(()) }
//! ```
//!
//! Migrations only ever add (new tables, columns with defaults, indexes) and are written to be
//! run again safely (`IF NOT EXISTS`), so an older version of the crate keeps working on a
//! newer schema, and a script can be applied twice. An applied migration is never edited: its
//! checksum is recorded in `reliable.schema_history`. The history is the crate's own, so it
//! never mixes with the application's migration tool.
use crate::queue::Queue;
use sha2::{Digest, Sha256};
use std::fmt;
use tokio_postgres::{Client, GenericClient};

/// One migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Migration {
    /// Its number, from 1, in order.
    pub version: i32,
    /// Its name, as in the file `V<version>__<name>.sql`.
    pub name: &'static str,
    /// Its SQL.
    pub sql: &'static str,
}

/// Every migration, in order. This version of the crate needs all of them.
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "init",
    sql: include_str!("../migrations/V1__init.sql"),
}];

/// The schema the crate's tables live in.
pub const SCHEMA: &str = "reliable";

/// Serialises concurrent migrations (several instances starting at once).
const LOCK: i64 = 0x7265_6c69_6162_6c65; // "reliable"

/// Create schema `reliable` if it is missing. Not `CREATE SCHEMA IF NOT EXISTS`, which needs
/// `CREATE` on the database even when the schema exists (a DBA may have created it for the
/// role).
const CREATE_SCHEMA: &str = "DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'reliable') THEN
        CREATE SCHEMA reliable;
    END IF;
END $$";

const HISTORY: &str = "
CREATE TABLE IF NOT EXISTS reliable.schema_history (
    version integer PRIMARY KEY,
    name text NOT NULL,
    checksum text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
";

/// The SHA-256 of a migration's SQL, in hex.
pub fn checksum(sql: &str) -> String {
    Sha256::digest(sql.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn required() -> i32 {
    MIGRATIONS.last().map_or(0, |m| m.version)
}

/// A schema this version of the crate can run on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    /// Every migration this version knows is applied, and no other.
    UpToDate {
        /// The last migration applied.
        version: i32,
    },
    /// Migrated by a newer version of the crate. Fine: migrations only add.
    Ahead {
        /// The last migration applied.
        applied: i32,
        /// The last migration this version knows.
        known: i32,
    },
}

/// A schema this version cannot run on, or a migration that could not run.
#[derive(Debug)]
pub enum SchemaError {
    /// A database error.
    Db(tokio_postgres::Error),
    /// pgmq (with `read_grouped_head`, 1.13 or later) is not installed, and cannot be
    /// installed from here: no `pgmq` extension is available to this server.
    PgmqMissing,
    /// pgmq is installed at a version without `read_grouped_head`: a DBA runs
    /// `ALTER EXTENSION pgmq UPDATE`.
    PgmqTooOld {
        /// The installed version.
        installed: String,
    },
    /// Migrations are missing: run [`migrate`], `reliable-command schema migrate`, or the
    /// script from [`sql`] with `from` = `applied`.
    Behind {
        /// The last migration applied.
        applied: i32,
        /// The last migration this version needs.
        required: i32,
    },
    /// Migration `version` was changed after it was applied, or its record is missing.
    Tampered {
        /// The migration.
        version: i32,
    },
    /// A queue [`check`] was given does not exist: create it with [`prepare`] in
    /// [`OnStart::Migrate`], [`Queue::ensure`], or the SQL of [`Queue::create_sql`].
    QueueMissing {
        /// The queue's name.
        name: String,
    },
    /// A queue [`check`] was given lacks the index [`Queue::read`] needs (made by
    /// reliable-command 0.1): create it as [`SchemaError::QueueMissing`] says.
    QueueIndexMissing {
        /// The queue's name.
        name: String,
    },
    /// A queue [`check`] was given has an invalid index, which a `CREATE INDEX CONCURRENTLY`
    /// that failed (or is still running) leaves: once no build is running, drop it and create
    /// it again.
    QueueIndexInvalid {
        /// The queue's name.
        name: String,
    },
    /// The role may not do what is needed (create, or use the schemas, the crate's table or
    /// a queue); nothing changed. A DBA can grant it, or apply [`sql`].
    NotPermitted {
        /// Each missing privilege, in words.
        missing: Vec<String>,
    },
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SchemaError::Db(e) => write!(f, "database: {e}"),
            SchemaError::PgmqMissing => write!(
                f,
                "pgmq 1.13 or later is not installed and no pgmq extension is available"
            ),
            SchemaError::PgmqTooOld { installed } => write!(
                f,
                "pgmq {installed} is installed, without read_grouped_head: a DBA runs \
                 `ALTER EXTENSION pgmq UPDATE` (1.13 or later)"
            ),
            SchemaError::QueueMissing { name } => write!(
                f,
                "queue {name} does not exist: run `reliable-command queue create {name}`"
            ),
            SchemaError::QueueIndexMissing { name } => write!(
                f,
                "queue {name} lacks its index {}: run `reliable-command queue create {name}`",
                Queue::new(name).map(|q| q.fifo_index()).unwrap_or_default()
            ),
            SchemaError::QueueIndexInvalid { name } => {
                let index = Queue::new(name).map(|q| q.fifo_index()).unwrap_or_default();
                write!(
                    f,
                    "queue {name}'s index {index} is invalid (a CREATE INDEX CONCURRENTLY that \
                     failed or is still running): once no build is running, `DROP INDEX \
                     pgmq.{index}` and run `reliable-command queue create {name}`"
                )
            }
            SchemaError::Behind { applied, required } => write!(
                f,
                "schema {SCHEMA} is at version {applied}, this version needs {required}: run \
                 `reliable-command schema migrate` or apply `reliable-command schema sql --from {applied}`"
            ),
            SchemaError::Tampered { version } => write!(
                f,
                "migration {version} differs from the one applied, or its record is missing"
            ),
            SchemaError::NotPermitted { missing } => write!(
                f,
                "the role lacks {}; nothing changed: a DBA can apply `reliable-command schema sql`",
                missing.join(", ")
            ),
        }
    }
}

impl std::error::Error for SchemaError {}

impl From<tokio_postgres::Error> for SchemaError {
    fn from(e: tokio_postgres::Error) -> Self {
        SchemaError::Db(e)
    }
}

/// What to do with the schema when the application starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnStart {
    /// Only check; fail if anything is missing. For roles that may not change the schema.
    Validate,
    /// Apply what is missing if the role may; otherwise fail, naming the missing privilege.
    Migrate,
}

/// pgmq as installed: missing, too old, or usable.
enum Pgmq {
    Missing,
    TooOld(String),
    Usable,
}

async fn pgmq(c: &impl GenericClient) -> Result<Pgmq, tokio_postgres::Error> {
    // the catalogs, not to_regprocedure: that fails without USAGE on schema pgmq
    let row = c
        .query_one(
            "SELECT (SELECT extversion FROM pg_extension WHERE extname = 'pgmq'),
                    EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                            WHERE n.nspname = 'pgmq' AND p.proname = 'read_grouped_head')",
            &[],
        )
        .await?;
    Ok(
        match (row.get::<_, Option<String>>(0), row.get::<_, bool>(1)) {
            (_, true) => Pgmq::Usable,
            (Some(v), false) => Pgmq::TooOld(v),
            (None, false) => Pgmq::Missing,
        },
    )
}

/// The schemas among `pgmq` and `reliable` that exist and that the role may not use.
async fn unusable(c: &impl GenericClient) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = c
        .query(
            "SELECT nspname FROM pg_namespace
             WHERE nspname IN ('pgmq', 'reliable') AND NOT has_schema_privilege(oid, 'USAGE')
             ORDER BY nspname",
            &[],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| format!("USAGE on schema {}", r.get::<_, String>(0)))
        .collect())
}

/// The highest applied version, after checking every applied migration this version knows.
async fn applied(c: &impl GenericClient) -> Result<i32, SchemaError> {
    let row = c
        .query_one(
            "SELECT to_regclass('reliable.schema_history') IS NOT NULL,
                    to_regclass('reliable.schema_history') IS NOT NULL
                    AND has_table_privilege('reliable.schema_history', 'SELECT')",
            &[],
        )
        .await?;
    if !row.get::<_, bool>(0) {
        return Ok(0);
    }
    if !row.get::<_, bool>(1) {
        return Err(SchemaError::NotPermitted {
            missing: vec!["SELECT on reliable.schema_history".into()],
        });
    }
    let rows = c
        .query(
            "SELECT version, checksum FROM reliable.schema_history ORDER BY version",
            &[],
        )
        .await?;
    let top = rows.last().map_or(0, |r| r.get::<_, i32>(0));
    for m in MIGRATIONS.iter().filter(|m| m.version <= top) {
        let recorded = rows.iter().find(|r| r.get::<_, i32>(0) == m.version);
        match recorded {
            Some(r) if r.get::<_, String>(1) == checksum(m.sql) => {}
            _ => return Err(SchemaError::Tampered { version: m.version }),
        }
    }
    Ok(top)
}

fn status(applied: i32) -> Result<Status, SchemaError> {
    let required = required();
    if applied < required {
        Err(SchemaError::Behind { applied, required })
    } else if applied > required {
        Ok(Status::Ahead {
            applied,
            known: required,
        })
    } else {
        Ok(Status::UpToDate { version: applied })
    }
}

/// The privileges among `privileges` that the role lacks on table `table`.
async fn lacking(
    c: &impl GenericClient,
    table: &str,
    privileges: &[&str],
) -> Result<Vec<String>, tokio_postgres::Error> {
    let mut missing = Vec::new();
    for p in privileges {
        let has: bool = c
            .query_one("SELECT has_table_privilege($1, $2)", &[&table, p])
            .await?
            .get(0);
        if !has {
            missing.push(format!("{p} on {table}"));
        }
    }
    Ok(missing)
}

/// Validate the schema and the role's use of it, reading only: pgmq, the migrations, the
/// crate's table, and each of `queues` (it exists, and the role may read and write it).
pub async fn check(c: &impl GenericClient, queues: &[&Queue]) -> Result<Status, SchemaError> {
    match pgmq(c).await? {
        Pgmq::Missing => return Err(SchemaError::PgmqMissing),
        Pgmq::TooOld(installed) => return Err(SchemaError::PgmqTooOld { installed }),
        Pgmq::Usable => {}
    }
    let missing = unusable(c).await?;
    if !missing.is_empty() {
        return Err(SchemaError::NotPermitted { missing });
    }
    let status = status(applied(c).await?)?;
    let mut missing = lacking(c, "reliable.tsq", &["SELECT", "INSERT", "UPDATE"]).await?;
    let seq: bool = c
        .query_one(
            "SELECT has_sequence_privilege('reliable.tsq_id_seq', 'USAGE')",
            &[],
        )
        .await?
        .get(0);
    if !seq {
        missing.push("USAGE on reliable.tsq_id_seq".into());
    }
    if !queues.is_empty() {
        missing.extend(lacking(c, "pgmq.meta", &["SELECT"]).await?);
        if !missing.is_empty() {
            return Err(SchemaError::NotPermitted { missing });
        }
    }
    for q in queues {
        if !q.exists(c).await? {
            return Err(SchemaError::QueueMissing {
                name: q.name().into(),
            });
        }
        if !q.has_fifo_index(c).await? {
            let name = q.name().into();
            return Err(if q.fifo_index_exists(c).await? {
                SchemaError::QueueIndexInvalid { name }
            } else {
                SchemaError::QueueIndexMissing { name }
            });
        }
        let table = format!("pgmq.q_{}", q.name());
        missing.extend(lacking(c, &table, &["SELECT", "INSERT", "UPDATE", "DELETE"]).await?);
    }
    if !missing.is_empty() {
        return Err(SchemaError::NotPermitted { missing });
    }
    Ok(status)
}

async fn may(c: &impl GenericClient, sql: &str) -> Result<bool, tokio_postgres::Error> {
    Ok(c.query_one(sql, &[]).await?.get(0))
}

/// Apply the missing migrations, installing pgmq first if it is missing and available. Safe to
/// run concurrently. If the role may not, nothing changes and the error names what is missing.
pub async fn migrate(c: &mut Client) -> Result<Status, SchemaError> {
    let tx = c.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&LOCK])
        .await?;
    let db_create = "SELECT has_database_privilege(current_database(), 'CREATE')";
    let mut missing = Vec::new();
    let install_pgmq = match pgmq(&tx).await? {
        Pgmq::Missing => true,
        Pgmq::TooOld(installed) => return Err(SchemaError::PgmqTooOld { installed }),
        Pgmq::Usable => false,
    };
    if install_pgmq {
        let available = may(
            &tx,
            "SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pgmq')",
        )
        .await?;
        if !available {
            return Err(SchemaError::PgmqMissing);
        }
        if !may(&tx, db_create).await? {
            missing.push("CREATE on the database (to install the pgmq extension)".to_string());
        }
    }
    let unusable = unusable(&tx).await?;
    if unusable.iter().any(|m| m.ends_with("reliable")) {
        // the history cannot be read, so what is pending is unknown
        missing.extend(unusable);
        return Err(SchemaError::NotPermitted { missing });
    }
    missing.extend(unusable);
    let from = applied(&tx).await?;
    let pending: Vec<&Migration> = MIGRATIONS.iter().filter(|m| m.version > from).collect();
    if !pending.is_empty() {
        let schema_exists = may(
            &tx,
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'reliable')",
        )
        .await?;
        let allowed = if schema_exists {
            may(&tx, "SELECT has_schema_privilege('reliable', 'CREATE')").await?
        } else {
            may(&tx, db_create).await?
        };
        if !allowed {
            missing.push(if schema_exists {
                "CREATE on schema reliable".to_string()
            } else {
                "CREATE on the database (to create schema reliable)".to_string()
            });
        }
    }
    if !missing.is_empty() {
        return Err(SchemaError::NotPermitted { missing });
    }
    if install_pgmq {
        tx.batch_execute("CREATE EXTENSION IF NOT EXISTS pgmq")
            .await?;
    }
    if !pending.is_empty() {
        tx.batch_execute(CREATE_SCHEMA).await?;
        tx.batch_execute(HISTORY).await?;
        for m in pending {
            tx.batch_execute(m.sql).await?;
            tx.execute(
                "INSERT INTO reliable.schema_history (version, name, checksum) VALUES ($1, $2, $3)",
                &[&m.version, &m.name, &checksum(m.sql)],
            )
            .await?;
        }
    }
    let result = status(applied(&tx).await?);
    tx.commit().await?;
    result
}

/// What an application calls on start: with [`OnStart::Migrate`], apply what is missing and
/// create each of `queues` if missing; then [`check`] the schema and the queues.
pub async fn prepare(
    c: &mut Client,
    on_start: OnStart,
    queues: &[&Queue],
) -> Result<Status, SchemaError> {
    if on_start == OnStart::Migrate {
        migrate(c).await?;
        for q in queues {
            q.ensure(&*c).await?;
        }
    }
    check(&*c, queues).await
}

/// The migrations after version `from`, as one script for psql, in one transaction. It does
/// not install pgmq, which a DBA installs first (`CREATE EXTENSION pgmq`, or pgmq's SQL
/// install). Running it again changes nothing.
pub fn sql(from: i32) -> String {
    let mut s = format!(
        "-- reliable-command {}: schema {SCHEMA}, migrations after {from}\n\
         -- requires pgmq 1.13 or later: CREATE EXTENSION IF NOT EXISTS pgmq;\n\
         BEGIN;\n{CREATE_SCHEMA};{HISTORY}",
        env!("CARGO_PKG_VERSION")
    );
    for m in MIGRATIONS.iter().filter(|m| m.version > from) {
        s.push_str(&format!(
            "\n-- V{}__{}\n{}\n",
            m.version,
            m.name,
            m.sql.trim_end()
        ));
        s.push_str(&format!(
            "INSERT INTO reliable.schema_history (version, name, checksum) \
             VALUES ({}, '{}', '{}') ON CONFLICT (version) DO NOTHING;\n",
            m.version,
            m.name,
            checksum(m.sql)
        ));
    }
    s.push_str("COMMIT;\n");
    s
}
