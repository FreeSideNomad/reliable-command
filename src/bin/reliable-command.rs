//! `reliable-command`: the schema and queues without the application.
//!
//! ```text
//! reliable-command schema status [QUEUE..]   check the schema and the queues (DATABASE_URL)
//! reliable-command schema migrate [QUEUE..]  apply what is missing, create the queues
//! reliable-command schema sql [--from N]     print the migrations after N (default 0)
//! reliable-command queue create NAME         create a queue if missing (DATABASE_URL)
//! reliable-command queue sql NAME            print the SQL that creates a queue
//! ```
use reliable_command::queue::Queue;
use reliable_command::schema::{self, OnStart};
use std::process::ExitCode;
use tokio_postgres::{Client, NoTls};

const USAGE: &str = "usage: reliable-command schema status [QUEUE..] | schema migrate [QUEUE..] \
                     | schema sql [--from N] | queue create NAME | queue sql NAME";

fn queues(names: &[&str]) -> Result<Vec<Queue>, String> {
    names
        .iter()
        .map(|n| Queue::new(n).map_err(|e| e.to_string()))
        .collect()
}

async fn connect() -> Result<Client, String> {
    let url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is not set".to_string())?;
    let (client, connection) = tokio_postgres::connect(&url, NoTls)
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection: {e}");
        }
    });
    Ok(client)
}

async fn run(args: &[&str]) -> Result<String, String> {
    match args {
        ["schema", "status", names @ ..] => {
            let qs = queues(names)?;
            let c = connect().await?;
            schema::check(&c, &qs.iter().collect::<Vec<_>>())
                .await
                .map(|s| format!("{s:?}"))
                .map_err(|e| e.to_string())
        }
        ["schema", "migrate", names @ ..] => {
            let qs = queues(names)?;
            let mut c = connect().await?;
            schema::prepare(&mut c, OnStart::Migrate, &qs.iter().collect::<Vec<_>>())
                .await
                .map(|s| format!("{s:?}"))
                .map_err(|e| e.to_string())
        }
        ["schema", "sql"] => Ok(schema::sql(0)),
        ["schema", "sql", "--from", n] => {
            let from = n.parse().map_err(|_| format!("not a version: {n}"))?;
            Ok(schema::sql(from))
        }
        ["queue", "create", name] => {
            let q = Queue::new(name).map_err(|e| e.to_string())?;
            let c = connect().await?;
            q.ensure(&c).await.map_err(|e| e.to_string())?;
            Ok(format!("queue {name} exists"))
        }
        ["queue", "sql", name] => Queue::new(name)
            .map(|q| q.create_sql())
            .map_err(|e| e.to_string()),
        _ => Err(USAGE.into()),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match run(&args).await {
        Ok(out) => {
            println!("{}", out.trim_end());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
