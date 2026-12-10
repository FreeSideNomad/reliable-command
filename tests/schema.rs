mod support;

use reliable_command::queue::Queue;
use reliable_command::schema::{self, MIGRATIONS, OnStart, SchemaError, Status};
use support::Pg;

fn required() -> i32 {
    MIGRATIONS.last().unwrap().version
}

/// The privileges a `NotPermitted` names.
fn missing(r: Result<Status, SchemaError>) -> Vec<String> {
    match r {
        Err(SchemaError::NotPermitted { missing }) => missing,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn migrate_installs_pgmq_and_the_schema_then_check_passes() {
    let pg = Pg::start().await;
    let mut c = pg.database("fresh").await;
    assert!(matches!(
        schema::check(&c, &[]).await,
        Err(SchemaError::PgmqMissing)
    ));
    let status = schema::migrate(&mut c).await.unwrap();
    assert_eq!(
        status,
        Status::UpToDate {
            version: required()
        }
    );
    assert_eq!(schema::check(&c, &[]).await.unwrap(), status);
    let tsq: bool = c
        .query_one("SELECT to_regclass('reliable.tsq') IS NOT NULL", &[])
        .await
        .unwrap()
        .get(0);
    assert!(tsq);
}

#[tokio::test]
async fn check_reports_missing_migrations_and_validate_refuses_to_start() {
    let pg = Pg::start().await;
    let mut c = pg.database("bare").await;
    c.batch_execute("CREATE EXTENSION pgmq").await.unwrap();
    let behind = schema::check(&c, &[]).await;
    assert!(
        matches!(behind, Err(SchemaError::Behind { applied: 0, required: r }) if r == required()),
        "{behind:?}"
    );
    assert!(matches!(
        schema::prepare(&mut c, OnStart::Validate, &[]).await,
        Err(SchemaError::Behind { .. })
    ));
    assert!(schema::prepare(&mut c, OnStart::Migrate, &[]).await.is_ok());
}

#[tokio::test]
async fn a_role_with_create_on_the_database_migrates_without_superuser() {
    let pg = Pg::start().await;
    pg.database("app").await;
    let mut c = pg
        .role(
            "app_owner",
            "app",
            "GRANT CREATE ON DATABASE app TO app_owner",
        )
        .await;
    let status = schema::migrate(&mut c).await.unwrap();
    assert_eq!(
        status,
        Status::UpToDate {
            version: required()
        }
    );
}

#[tokio::test]
async fn a_role_without_privileges_changes_nothing_and_is_told_what_is_missing() {
    let pg = Pg::start().await;
    let admin = pg.database("locked").await;
    let mut c = pg.role("app_user", "locked", "SELECT 1").await;
    match schema::migrate(&mut c).await {
        Err(SchemaError::NotPermitted { missing }) => {
            assert_eq!(missing.len(), 2, "{missing:?}");
            assert!(missing[0].contains("pgmq"), "{missing:?}");
            assert!(missing[1].contains("schema reliable"), "{missing:?}");
        }
        other => panic!("{other:?}"),
    }
    let pgmq: bool = admin
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgmq')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!pgmq);
    // once pgmq and the schema's privilege are granted, the same role migrates
    admin
        .batch_execute("CREATE EXTENSION pgmq; CREATE SCHEMA reliable AUTHORIZATION app_user;")
        .await
        .unwrap();
    // pgmq is installed now, but the role may not use its schema
    match schema::check(&c, &[]).await {
        Err(SchemaError::NotPermitted { missing }) => {
            assert_eq!(missing, ["USAGE on schema pgmq"]);
        }
        other => panic!("{other:?}"),
    }
    match schema::migrate(&mut c).await {
        Err(SchemaError::NotPermitted { missing }) => {
            assert_eq!(missing, ["USAGE on schema pgmq"]);
        }
        other => panic!("{other:?}"),
    }
    admin
        .batch_execute("GRANT USAGE ON SCHEMA pgmq TO app_user")
        .await
        .unwrap();
    let r = schema::migrate(&mut c).await;
    assert!(r.is_ok(), "{r:?}");
}

#[tokio::test]
async fn a_changed_migration_is_reported_as_tampered() {
    let pg = Pg::start().await;
    let mut c = pg.admin().await;
    schema::migrate(&mut c).await.unwrap();
    c.execute(
        "UPDATE reliable.schema_history SET checksum = 'x' WHERE version = 1",
        &[],
    )
    .await
    .unwrap();
    assert!(matches!(
        schema::check(&c, &[]).await,
        Err(SchemaError::Tampered { version: 1 })
    ));
    assert!(matches!(
        schema::migrate(&mut c).await,
        Err(SchemaError::Tampered { version: 1 })
    ));
}

#[tokio::test]
async fn a_schema_migrated_by_a_newer_version_is_accepted() {
    let pg = Pg::start().await;
    let mut c = pg.admin().await;
    schema::migrate(&mut c).await.unwrap();
    let newer = required() + 1;
    c.execute(
        "INSERT INTO reliable.schema_history (version, name, checksum) VALUES ($1, 'later', 'y')",
        &[&newer],
    )
    .await
    .unwrap();
    let ahead = Status::Ahead {
        applied: newer,
        known: required(),
    };
    assert_eq!(schema::check(&c, &[]).await.unwrap(), ahead);
    assert_eq!(schema::migrate(&mut c).await.unwrap(), ahead);
}

#[tokio::test]
async fn concurrent_migrations_all_succeed() {
    let pg = Pg::start().await;
    pg.database("race").await;
    let url = pg.url("postgres", "race");
    let mut clients = Vec::new();
    for _ in 0..3 {
        clients.push(support::connect(&url).await);
    }
    let tasks: Vec<_> = clients
        .into_iter()
        .map(|mut c| tokio::spawn(async move { schema::migrate(&mut c).await.map(|_| ()) }))
        .collect();
    for t in tasks {
        assert!(t.await.unwrap().is_ok());
    }
}

#[tokio::test]
async fn the_sql_script_migrates_and_can_be_applied_twice() {
    let pg = Pg::start().await;
    pg.database("dba")
        .await
        .batch_execute("CREATE EXTENSION pgmq")
        .await
        .unwrap();
    // the schema's owner, without CREATE on the database, can apply it
    let c = pg
        .role(
            "deployer",
            "dba",
            "CREATE SCHEMA reliable AUTHORIZATION deployer; GRANT USAGE ON SCHEMA pgmq TO deployer",
        )
        .await;
    let script = schema::sql(0);
    c.batch_execute(&script).await.unwrap();
    c.batch_execute(&script).await.unwrap();
    assert_eq!(
        schema::check(&c, &[]).await.unwrap(),
        Status::UpToDate {
            version: required()
        }
    );
    assert!(!schema::sql(required()).contains("V1__init"));
}

#[tokio::test]
async fn check_names_each_privilege_the_role_lacks_on_the_crates_tables() {
    let pg = Pg::start().await;
    let mut admin = pg.database("app").await;
    schema::migrate(&mut admin).await.unwrap();
    let c = pg
        .role(
            "worker",
            "app",
            "GRANT USAGE ON SCHEMA pgmq, reliable TO worker",
        )
        .await;
    assert_eq!(
        missing(schema::check(&c, &[]).await),
        ["SELECT on reliable.schema_history"]
    );
    admin
        .batch_execute("GRANT SELECT ON reliable.schema_history TO worker")
        .await
        .unwrap();
    assert_eq!(
        missing(schema::check(&c, &[]).await),
        [
            "SELECT on reliable.tsq",
            "INSERT on reliable.tsq",
            "UPDATE on reliable.tsq",
            "USAGE on reliable.tsq_id_seq"
        ]
    );
    admin
        .batch_execute(
            "GRANT SELECT, INSERT, UPDATE ON reliable.tsq TO worker;
             GRANT USAGE ON reliable.tsq_id_seq TO worker;",
        )
        .await
        .unwrap();
    assert_eq!(
        schema::check(&c, &[]).await.unwrap(),
        Status::UpToDate {
            version: required()
        }
    );
}

#[tokio::test]
async fn prepare_creates_the_queues_and_check_names_what_a_worker_lacks_on_them() {
    let pg = Pg::start().await;
    let mut admin = pg.database("app").await;
    schema::migrate(&mut admin).await.unwrap();
    let q = Queue::new("jobs").unwrap();
    // Validate creates nothing
    assert!(matches!(
        schema::prepare(&mut admin, OnStart::Validate, &[&q]).await,
        Err(SchemaError::QueueMissing { name }) if name == "jobs"
    ));
    schema::prepare(&mut admin, OnStart::Migrate, &[&q])
        .await
        .unwrap();
    assert!(q.exists(&admin).await.unwrap());
    let c = pg
        .role(
            "worker",
            "app",
            "GRANT USAGE ON SCHEMA pgmq, reliable TO worker;
             GRANT SELECT ON reliable.schema_history TO worker;
             GRANT SELECT, INSERT, UPDATE ON reliable.tsq TO worker;
             GRANT USAGE ON reliable.tsq_id_seq TO worker;",
        )
        .await;
    assert_eq!(
        missing(schema::check(&c, &[&q]).await),
        ["SELECT on pgmq.meta"]
    );
    admin
        .batch_execute("GRANT SELECT ON pgmq.meta TO worker")
        .await
        .unwrap();
    assert_eq!(
        missing(schema::check(&c, &[&q]).await),
        [
            "SELECT on pgmq.q_jobs",
            "INSERT on pgmq.q_jobs",
            "UPDATE on pgmq.q_jobs",
            "DELETE on pgmq.q_jobs"
        ]
    );
    admin
        .batch_execute("GRANT SELECT, INSERT, UPDATE, DELETE ON pgmq.q_jobs TO worker")
        .await
        .unwrap();
    assert_eq!(
        schema::prepare(&mut admin, OnStart::Validate, &[&q])
            .await
            .unwrap(),
        schema::check(&c, &[&q]).await.unwrap()
    );
    // the queue exists, so ensure needs no CREATE on schema pgmq
    q.ensure(&c).await.unwrap();
}

#[tokio::test]
async fn a_pgmq_without_read_grouped_head_is_reported_with_its_version() {
    let pg = Pg::start().await;
    let mut c = pg.database("old").await;
    c.batch_execute(
        "CREATE EXTENSION pgmq;
         DO $$ DECLARE f regprocedure; BEGIN
             FOR f IN SELECT p.oid::regprocedure FROM pg_proc p
                      JOIN pg_namespace n ON n.oid = p.pronamespace
                      WHERE n.nspname = 'pgmq' AND p.proname = 'read_grouped_head' LOOP
                 EXECUTE format('ALTER EXTENSION pgmq DROP FUNCTION %s', f);
                 EXECUTE format('DROP FUNCTION %s', f);
             END LOOP;
         END $$;",
    )
    .await
    .unwrap();
    for r in [schema::check(&c, &[]).await, schema::migrate(&mut c).await] {
        assert!(
            matches!(&r, Err(SchemaError::PgmqTooOld { installed }) if installed == "1.13.2"),
            "{r:?}"
        );
    }
}

#[test]
fn every_migration_is_numbered_in_order_from_one() {
    for (i, m) in MIGRATIONS.iter().enumerate() {
        assert_eq!(m.version, i as i32 + 1);
    }
    assert_eq!(schema::checksum("a").len(), 64);
}

#[tokio::test]
async fn check_says_how_to_replace_an_invalid_fifo_index() {
    let pg = Pg::start().await;
    let mut admin = pg.database("app").await;
    let q = Queue::new("jobs").unwrap();
    schema::prepare(&mut admin, OnStart::Migrate, &[&q])
        .await
        .unwrap();
    // what a failed CREATE INDEX CONCURRENTLY leaves
    admin
        .batch_execute(
            "UPDATE pg_index SET indisvalid = false \
             WHERE indexrelid = 'pgmq.rc_fifo_jobs'::regclass",
        )
        .await
        .unwrap();
    let e = schema::check(&admin, &[&q]).await.unwrap_err();
    assert!(
        matches!(&e, SchemaError::QueueIndexInvalid { name } if name == "jobs"),
        "{e:?}"
    );
    assert!(
        e.to_string().contains("DROP INDEX pgmq.rc_fifo_jobs"),
        "{e}"
    );
    admin
        .batch_execute("DROP INDEX pgmq.rc_fifo_jobs")
        .await
        .unwrap();
    q.ensure(&admin).await.unwrap();
    schema::check(&admin, &[&q]).await.unwrap();
}

#[tokio::test]
async fn check_names_a_queue_without_its_fifo_index() {
    let pg = Pg::start().await;
    let mut admin = pg.database("app").await;
    schema::migrate(&mut admin).await.unwrap();
    let q = Queue::new("jobs").unwrap();
    // made by reliable-command 0.1: pgmq's queue, no index
    admin
        .execute("SELECT pgmq.create('jobs')", &[])
        .await
        .unwrap();
    let e = schema::check(&admin, &[&q]).await.unwrap_err();
    assert!(
        matches!(&e, SchemaError::QueueIndexMissing { name } if name == "jobs"),
        "{e:?}"
    );
    assert!(
        e.to_string().contains("reliable-command queue create jobs"),
        "{e}"
    );
    schema::prepare(&mut admin, OnStart::Migrate, &[&q])
        .await
        .unwrap();
    schema::check(&admin, &[&q]).await.unwrap();
}
