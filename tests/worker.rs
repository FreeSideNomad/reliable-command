mod support;

use reliable_command::tsq;
use reliable_command::worker::{self, Config, Disposition, Failure, Handler};
use serde_json::{Value, json};
use support::Script;

#[test]
fn the_backoff_follows_the_schedule_and_repeats_its_last_step() {
    let cfg = Config::default();
    assert_eq!((cfg.max_attempts, cfg.visibility_secs), (3, 30));
    let waits: Vec<i32> = (1..=5).map(|a| cfg.backoff(a)).collect();
    assert_eq!(waits, [10, 60, 300, 300, 300]);
    let none = Config {
        backoff_secs: vec![],
        ..Config::default()
    };
    assert_eq!(none.backoff(1), 30);
}

#[test]
fn a_transient_failure_is_retried_until_the_attempts_are_used_up() {
    let cfg = Config::default();
    let transient = Err(Failure::Transient("blip".into()));
    assert_eq!(
        worker::disposition(&cfg, &transient, 1),
        Disposition::Retry { secs: 10 }
    );
    assert_eq!(
        worker::disposition(&cfg, &transient, 2),
        Disposition::Retry { secs: 60 }
    );
    assert_eq!(
        worker::disposition(&cfg, &transient, 3),
        Disposition::Troubleshoot {
            reason: "blip (after 3 attempts)".into()
        }
    );
    let permanent = Err(Failure::Permanent("bad".into()));
    assert_eq!(
        worker::disposition(&cfg, &permanent, 1),
        Disposition::Troubleshoot {
            reason: "bad".into()
        }
    );
    assert_eq!(worker::disposition(&cfg, &Ok(()), 1), Disposition::Done);
}

#[tokio::test]
async fn finished_messages_are_deleted_and_each_group_runs_in_order() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    for (n, group) in [(1, "a"), (2, "b"), (3, "a"), (4, "b")] {
        q.send(&c, &json!({ "n": n }), group).await.unwrap();
    }
    while worker::run_once(&mut c, &q, &h, &support::cfg())
        .await
        .unwrap()
    {}
    let done = support::done(&c).await;
    let pos = |n| done.iter().position(|x| *x == n).unwrap();
    assert!(pos(1) < pos(3) && pos(2) < pos(4), "{done:?}");
    assert_eq!(support::queued(&c).await, 0);
}

#[tokio::test]
async fn run_once_with_a_prepared_read_runs_each_group_in_order() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    for (n, group) in [(1, "a"), (2, "b"), (3, "a"), (4, "b")] {
        q.send(&c, &json!({ "n": n }), group).await.unwrap();
    }
    let read = q.prepare_read(&c).await.unwrap();
    while worker::run_once_with(&mut c, &q, &h, &support::cfg(), &read)
        .await
        .unwrap()
    {}
    let done = support::done(&c).await;
    let pos = |n| done.iter().position(|x| *x == n).unwrap();
    assert!(pos(1) < pos(3) && pos(2) < pos(4), "{done:?}");
    assert_eq!(support::queued(&c).await, 0);
}

#[tokio::test]
async fn a_transient_failure_waits_its_backoff_and_holds_its_group() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    let first = q
        .send(&c, &json!({"n": 1, "transient": 1}), "a")
        .await
        .unwrap();
    q.send(&c, &json!({"n": 2}), "a").await.unwrap();
    assert!(
        worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
    );
    let wait = support::hidden_for(&c, first).await;
    assert!((5.0..=10.0).contains(&wait), "{wait}");
    // the group waits: nothing else is ready
    assert!(
        !worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
    );
    support::expire_hiding(&c).await;
    while worker::run_once(&mut c, &q, &h, &support::cfg())
        .await
        .unwrap()
    {}
    assert_eq!(support::done(&c).await, [1, 2]);
}

#[tokio::test]
async fn used_up_attempts_park_the_message_and_its_group_waits() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    q.send(&c, &json!({"n": 1, "transient": 9}), "a")
        .await
        .unwrap();
    q.send(&c, &json!({"n": 2}), "a").await.unwrap();
    q.send(&c, &json!({"n": 3}), "b").await.unwrap();
    for _ in 0..3 {
        while worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
        {}
        support::expire_waits(&c).await;
    }
    assert_eq!(h.calls(1), 3);
    assert_eq!(support::done(&c).await, [3]);
    let items = tsq::list(&c, &q).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].reason, "1 not yet (after 3 attempts)");
    assert_eq!(items[0].attempts, 3);
    // parked: the group's next message stays behind it
    support::expire_waits(&c).await;
    assert!(
        !worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
    );
    assert_eq!(h.calls(2), 0);
}

#[tokio::test]
async fn a_permanent_failure_is_parked_at_once() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    q.send(&c, &json!({"n": 1, "permanent": true}), "a")
        .await
        .unwrap();
    assert!(
        worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
    );
    let items = tsq::list(&c, &q).await.unwrap();
    assert_eq!(
        (items[0].reason.as_str(), items[0].attempts),
        ("1 cannot run", 1)
    );
    assert_eq!(h.calls(1), 1);
}

#[tokio::test]
async fn a_message_read_too_often_is_parked_without_running() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    // three workers read it and died before finishing
    for _ in 0..3 {
        q.read(&c, 30).await.unwrap().unwrap();
        support::expire_hiding(&c).await;
    }
    assert!(
        worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
    );
    assert_eq!(h.calls(1), 0);
    let items = tsq::list(&c, &q).await.unwrap();
    assert!(
        items[0].reason.starts_with("read 4 times"),
        "{}",
        items[0].reason
    );
}

#[tokio::test]
async fn run_stops_when_told_and_when_its_stop_sender_is_dropped() {
    let (pg, mut c, q) = support::ready().await;
    let h = Script::default();
    q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let stopper = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        tx.send(true).unwrap();
    });
    let cfg = support::cfg();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        worker::run(&mut c, &q, &h, &cfg, rx),
    )
    .await
    .expect("run stops")
    .unwrap();
    stopper.await.unwrap();
    assert_eq!(support::done(&c).await, [1]);

    let mut c2 = pg.admin().await;
    let (tx, rx) = tokio::sync::watch::channel(false);
    drop(tx);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        worker::run(&mut c2, &q, &h, &cfg, rx),
    )
    .await
    .expect("run stops when the sender is gone")
    .unwrap();
}

#[tokio::test]
async fn transient_database_errors_are_told_apart() {
    let (pg, c, _q) = support::ready().await;
    let err = c.query_one("SELECT 1 / 0", &[]).await.unwrap_err();
    assert!(!reliable_command::is_transient(&err));
    c.batch_execute("CREATE TABLE t (id int); INSERT INTO t VALUES (1)")
        .await
        .unwrap();
    let mut holder = pg.admin().await;
    let tx = holder.transaction().await.unwrap();
    tx.execute("SELECT * FROM t FOR UPDATE", &[]).await.unwrap();
    c.batch_execute("SET lock_timeout = '50ms'").await.unwrap();
    let err = c
        .query_one("SELECT * FROM t FOR UPDATE", &[])
        .await
        .unwrap_err();
    assert!(reliable_command::is_transient(&err), "{err:?}");
    tx.rollback().await.unwrap();
    c.batch_execute("SET statement_timeout = '50ms'")
        .await
        .unwrap();
    let err = c.query_one("SELECT pg_sleep(1)", &[]).await.unwrap_err();
    assert!(reliable_command::is_transient(&err), "{err:?}");
}

/// Records the connection's `statement_timeout` as the handler sees it.
#[derive(Default)]
struct Timeout(std::sync::Mutex<Option<String>>);

impl Handler for Timeout {
    async fn handle(&self, c: &mut tokio_postgres::Client, _: &Value) -> Result<(), Failure> {
        let t: String = c
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        *self.0.lock().unwrap() = Some(t);
        Ok(())
    }
}

#[tokio::test]
async fn run_bounds_each_statement_below_the_visibility() {
    let (_pg, mut c, q) = support::ready().await;
    q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    let h = Timeout::default();
    let cfg = Config {
        statement_timeout_secs: 7,
        ..support::cfg()
    };
    assert!(cfg.statement_timeout_secs < cfg.visibility_secs);
    assert!(Config::default().statement_timeout_secs < Config::default().visibility_secs);
    let (tx, rx) = tokio::sync::watch::channel(false);
    let stopper = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        tx.send(true).unwrap();
    });
    worker::run(&mut c, &q, &h, &cfg, rx).await.unwrap();
    stopper.await.unwrap();
    assert_eq!(h.0.lock().unwrap().as_deref(), Some("7s"));
}
