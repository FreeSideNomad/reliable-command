#![allow(dead_code)]

use reliable_command::queue::Queue;
use reliable_command::schema;
use reliable_command::worker::{Config, Failure, Handler};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::{Client, NoTls, Transaction};

/// PostgreSQL 17 with pgmq 1.13.2 available (not installed) in each new database.
pub struct Pg {
    port: u16,
    _container: ContainerAsync<Postgres>,
}

pub async fn connect(url: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

impl Pg {
    pub async fn start() -> Pg {
        let container = Postgres::default()
            .with_name("ghcr.io/pgmq/pg17-pgmq")
            .with_tag("v1.13.2")
            .start()
            .await
            .unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        Pg {
            port,
            _container: container,
        }
    }

    pub fn url(&self, user: &str, db: &str) -> String {
        format!("postgres://{user}:{user}@127.0.0.1:{}/{db}", self.port)
    }

    /// The superuser on the default database.
    pub async fn admin(&self) -> Client {
        connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{}/postgres",
            self.port
        ))
        .await
    }

    /// A new, empty database (no pgmq), owned by the superuser.
    pub async fn database(&self, name: &str) -> Client {
        self.admin()
            .await
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
        connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{}/{name}",
            self.port
        ))
        .await
    }

    /// A login role `name` (password `name`), with `grants` run in database `db` as the
    /// superuser.
    pub async fn role(&self, name: &str, db: &str, grants: &str) -> Client {
        self.admin()
            .await
            .batch_execute(&format!("CREATE ROLE {name} LOGIN PASSWORD '{name}'"))
            .await
            .unwrap();
        let su = connect(&format!(
            "postgres://postgres:postgres@127.0.0.1:{}/{db}",
            self.port
        ))
        .await;
        su.batch_execute(grants).await.unwrap();
        connect(&self.url(name, db)).await
    }
}

/// A migrated database with queue `jobs` and the test handler's table.
pub async fn ready() -> (Pg, Client, Queue) {
    let pg = Pg::start().await;
    let mut c = pg.admin().await;
    schema::migrate(&mut c).await.unwrap();
    let q = Queue::new("jobs").unwrap();
    q.ensure(&c).await.unwrap();
    c.batch_execute(
        "CREATE TABLE done (seq serial, n integer);
         CREATE TABLE cancelled (n integer);",
    )
    .await
    .unwrap();
    (pg, c, q)
}

/// Fast settings for tests: no idle wait to speak of.
pub fn cfg() -> Config {
    Config {
        idle: std::time::Duration::from_millis(10),
        ..Config::default()
    }
}

/// A scripted handler. Body `{"n": 1}` succeeds and records `n` in `done`;
/// `{"n": 1, "transient": 2}` fails transiently on its first 2 attempts;
/// `{"n": 1, "permanent": true}` always fails permanently. Cancelling records `n` in
/// `cancelled`, unless the body has `"refuse_cancel": true`.
#[derive(Default)]
pub struct Script {
    calls: Mutex<HashMap<i64, i64>>,
}

impl Script {
    pub fn calls(&self, n: i64) -> i64 {
        *self.calls.lock().unwrap().get(&n).unwrap_or(&0)
    }
}

impl Handler for Script {
    async fn handle(&self, c: &mut Client, body: &Value) -> Result<(), Failure> {
        let n = body["n"].as_i64().unwrap();
        let call = {
            let mut calls = self.calls.lock().unwrap();
            let e = calls.entry(n).or_default();
            *e += 1;
            *e
        };
        if body["permanent"] == true {
            return Err(Failure::Permanent(format!("{n} cannot run")));
        }
        if call <= body["transient"].as_i64().unwrap_or(0) {
            return Err(Failure::Transient(format!("{n} not yet")));
        }
        c.execute("INSERT INTO done (n) VALUES ($1)", &[&(n as i32)])
            .await
            .map_err(|e| Failure::Transient(e.to_string()))?;
        Ok(())
    }

    async fn cancelled(&self, tx: &Transaction<'_>, body: &Value) -> Result<(), String> {
        if body["refuse_cancel"] == true {
            return Err("refused".into());
        }
        let n = body["n"].as_i64().unwrap() as i32;
        tx.execute("INSERT INTO cancelled (n) VALUES ($1)", &[&n])
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

/// The `n` the handler finished, in the order it finished them.
pub async fn done(c: &Client) -> Vec<i32> {
    c.query("SELECT n FROM done ORDER BY seq", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
}

/// Messages still in queue `jobs`.
pub async fn queued(c: &Client) -> i64 {
    c.query_one("SELECT count(*) FROM pgmq.q_jobs", &[])
        .await
        .unwrap()
        .get(0)
}

/// Make every queued message visible now, as if its hiding time had passed (parked ones too).
pub async fn expire_hiding(c: &Client) {
    c.execute("UPDATE pgmq.q_jobs SET vt = clock_timestamp()", &[])
        .await
        .unwrap();
}

/// Make every message visible now except parked ones.
pub async fn expire_waits(c: &Client) {
    c.execute(
        "UPDATE pgmq.q_jobs SET vt = clock_timestamp() WHERE vt <> 'infinity'",
        &[],
    )
    .await
    .unwrap();
}

/// Seconds until message `msg_id` is visible.
pub async fn hidden_for(c: &Client, msg_id: i64) -> f64 {
    c.query_one(
        "SELECT extract(epoch FROM vt - clock_timestamp())::float8 FROM pgmq.q_jobs WHERE msg_id = $1",
        &[&msg_id],
    )
    .await
    .unwrap()
    .get(0)
}
