//! A worker that prints each message, against the database in `DATABASE_URL`:
//!
//! ```text
//! DATABASE_URL=postgres://postgres:postgres@localhost/postgres cargo run --example echo
//! ```
use reliable_command::queue::Queue;
use reliable_command::schema::{self, OnStart};
use reliable_command::worker::{self, Config, Failure, Handler};
use serde_json::{Value, json};
use tokio_postgres::{Client, NoTls};

struct Echo;

impl Handler for Echo {
    async fn handle(&self, _c: &mut Client, body: &Value) -> Result<(), Failure> {
        println!("{body}");
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL")?;
    let (mut c, connection) = tokio_postgres::connect(&url, NoTls).await?;
    tokio::spawn(connection);
    let q = Queue::new("echo")?;
    schema::prepare(&mut c, OnStart::Migrate, &[&q]).await?;
    for n in 1..=3 {
        q.send(&c, &json!({ "n": n }), "greetings").await?;
    }
    while worker::run_once(&mut c, &q, &Echo, &Config::default()).await? {}
    Ok(())
}
