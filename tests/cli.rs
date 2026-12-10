mod support;

use std::process::Command;

fn cli(args: &[&str], url: Option<&str>) -> (bool, String, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_reliable-command"));
    cmd.args(args).env_remove("DATABASE_URL");
    if let Some(url) = url {
        cmd.env("DATABASE_URL", url);
    }
    let out = cmd.output().unwrap();
    (
        out.status.success(),
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8(out.stderr).unwrap(),
    )
}

#[test]
fn the_sql_commands_need_no_database() {
    let (ok, out, _) = cli(&["schema", "sql"], None);
    assert!(
        ok && out.contains("V1__init") && out.trim_end().ends_with("COMMIT;"),
        "{out}"
    );
    let (ok, out, _) = cli(&["schema", "sql", "--from", "1"], None);
    assert!(ok && !out.contains("V1__init"), "{out}");
    let (ok, out, _) = cli(&["queue", "sql", "jobs"], None);
    assert!(ok);
    assert_eq!(
        out,
        "SELECT pgmq.create('jobs');\n\
         CREATE INDEX IF NOT EXISTS rc_fifo_jobs ON pgmq.q_jobs \
         ((COALESCE(headers->>'x-pgmq-group', '_default_fifo_group')), msg_id);\n"
    );
    let (ok, _, err) = cli(&["queue", "sql", "Bad-Name"], None);
    assert!(!ok && err.contains("invalid queue name"), "{err}");
    let (ok, _, err) = cli(&["nonsense"], None);
    assert!(!ok && err.starts_with("usage:"), "{err}");
}

#[tokio::test]
async fn status_migrate_and_queue_create_work_against_a_database() {
    let pg = support::Pg::start().await;
    pg.database("ops").await;
    let url = pg.url("postgres", "ops");
    let (ok, _, err) = cli(&["schema", "status"], Some(&url));
    assert!(!ok && err.contains("pgmq"), "{err}");
    let (ok, out, err) = cli(&["schema", "migrate"], Some(&url));
    assert!(ok && out.starts_with("UpToDate"), "{out}{err}");
    let (ok, out, _) = cli(&["schema", "status"], Some(&url));
    assert!(ok && out.starts_with("UpToDate"), "{out}");
    let (ok, out, err) = cli(&["queue", "create", "jobs"], Some(&url));
    assert!(ok && out.contains("jobs"), "{out}{err}");
    let (ok, out, err) = cli(&["schema", "migrate", "events"], Some(&url));
    assert!(ok && out.starts_with("UpToDate"), "{out}{err}");
    let (ok, out, _) = cli(&["schema", "status", "jobs", "events"], Some(&url));
    assert!(ok && out.starts_with("UpToDate"), "{out}");
    let (ok, _, err) = cli(&["schema", "status", "other"], Some(&url));
    assert!(!ok && err.contains("queue other does not exist"), "{err}");
    let (ok, _, err) = cli(&["schema", "status"], None);
    assert!(!ok && err.contains("DATABASE_URL"), "{err}");
}
