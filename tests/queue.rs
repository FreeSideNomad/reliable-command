mod support;

use reliable_command::queue::Queue;
use serde_json::json;

#[test]
fn queue_names_are_checked() {
    for good in ["jobs", "ledger_commands", "q1"] {
        assert!(Queue::new(good).is_ok(), "{good}");
    }
    let long = "a".repeat(48);
    for bad in [
        "",
        "1jobs",
        "Jobs",
        "jOBS",
        "jobs-x",
        "jobs;drop",
        long.as_str(),
    ] {
        assert!(Queue::new(bad).is_err(), "{bad}");
    }
    assert_eq!(
        Queue::new("jobs").unwrap().create_sql(),
        "SELECT pgmq.create('jobs');\n"
    );
}

#[tokio::test]
async fn ensure_creates_a_queue_once() {
    let (_pg, c, _q) = support::ready().await;
    let q = Queue::new("other").unwrap();
    assert!(!q.exists(&c).await.unwrap());
    q.ensure(&c).await.unwrap();
    q.ensure(&c).await.unwrap();
    assert!(q.exists(&c).await.unwrap());
}

#[tokio::test]
async fn ensure_on_an_existing_queue_takes_no_lock_on_it() {
    let (pg, c, q) = support::ready().await;
    let mut holder = pg.admin().await;
    let tx = holder.transaction().await.unwrap();
    tx.batch_execute("LOCK TABLE pgmq.q_jobs IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    c.batch_execute("SET lock_timeout = '200ms'").await.unwrap();
    q.ensure(&c).await.unwrap();
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn a_group_gives_one_message_at_a_time_in_order() {
    let (_pg, c, q) = support::ready().await;
    let a1 = q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    q.send(&c, &json!({"n": 2}), "a").await.unwrap();
    let b1 = q.send(&c, &json!({"n": 3}), "b").await.unwrap();
    let first = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!((first.msg_id, first.read_ct), (a1, 1));
    assert_eq!(first.fifo_group.as_deref(), Some("a"));
    // a's head is hidden, so a waits; b's head is next
    let second = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!(second.msg_id, b1);
    assert!(q.read(&c, 30).await.unwrap().is_none());
    assert!(q.delete(&c, &first).await.unwrap());
    let third = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!(third.body, json!({"n": 2}));
}

#[tokio::test]
async fn writes_after_a_lost_lease_change_nothing() {
    let (_pg, c, q) = support::ready().await;
    q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    let stale = q.read(&c, 30).await.unwrap().unwrap();
    support::expire_hiding(&c).await;
    let current = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!(current.read_ct, 2);
    assert!(!q.hide(&c, &stale, 0).await.unwrap());
    assert!(!q.delete(&c, &stale).await.unwrap());
    assert!(support::hidden_for(&c, current.msg_id).await > 25.0);
    assert!(q.hide(&c, &current, 10).await.unwrap());
    let left = support::hidden_for(&c, current.msg_id).await;
    assert!((5.0..=10.0).contains(&left), "{left}");
    assert!(q.delete(&c, &current).await.unwrap());
}
