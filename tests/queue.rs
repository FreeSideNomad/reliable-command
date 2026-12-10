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
        "SELECT pgmq.create('jobs');\n\
         CREATE INDEX IF NOT EXISTS q_jobs_fifo ON pgmq.q_jobs \
         ((COALESCE(headers->>'x-pgmq-group', '_default_fifo_group')), msg_id);\n"
    );
}

async fn has_fifo_index(c: &tokio_postgres::Client, queue: &str) -> bool {
    c.query_one(
        "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'pgmq' AND indexname = $1)",
        &[&format!("q_{queue}_fifo")],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn ensure_creates_the_fifo_index_also_on_a_queue_made_before_it() {
    let (_pg, c, _q) = support::ready().await;
    let q = Queue::new("older").unwrap();
    // a queue created by an earlier version: pgmq's table, no index
    c.execute("SELECT pgmq.create('older')", &[]).await.unwrap();
    assert!(!has_fifo_index(&c, "older").await);
    q.ensure(&c).await.unwrap();
    assert!(has_fifo_index(&c, "older").await);
    let fresh = Queue::new("fresh").unwrap();
    fresh.ensure(&c).await.unwrap();
    assert!(has_fifo_index(&c, "fresh").await);
}

#[tokio::test]
async fn a_deep_queue_is_read_through_its_indexes_one_head_per_group() {
    let (_pg, c, q) = support::ready().await;
    // 200 groups, 20 messages each, sent interleaved: 4,000 deep
    c.batch_execute(
        "SELECT pgmq.send_batch('jobs', array_agg('{}'::jsonb), \
                array_agg(jsonb_build_object('x-pgmq-group', 'g' || (i % 200)))) \
         FROM generate_series(1, 4000) i; ANALYZE pgmq.q_jobs",
    )
    .await
    .unwrap();
    c.batch_execute(&format!("PREPARE r(integer) AS {}", q.read_sql()))
        .await
        .unwrap();
    let plan: Vec<String> = c
        .query("EXPLAIN EXECUTE r(30)", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    let plan = plan.join("\n");
    assert!(!plan.contains("Seq Scan"), "{plan}");
    assert!(plan.contains("q_jobs_fifo"), "{plan}");
    let mut seen = std::collections::HashSet::new();
    for _ in 0..200 {
        let m = q.read(&c, 30).await.unwrap().unwrap();
        assert!(seen.insert(m.fifo_group.clone().unwrap()), "{m:?}");
        // each group's head is its oldest message: g<k>'s first is message k (k = 1..199), g0's is 200
        let k: i64 = m.fifo_group.as_deref().unwrap()[1..].parse().unwrap();
        assert_eq!(m.msg_id, if k == 0 { 200 } else { k }, "{m:?}");
    }
    // every head is now hidden: nothing else may be read
    assert!(q.read(&c, 30).await.unwrap().is_none());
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
