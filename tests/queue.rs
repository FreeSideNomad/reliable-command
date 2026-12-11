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
         CREATE INDEX IF NOT EXISTS rc_fifo_jobs ON pgmq.q_jobs \
         ((COALESCE(headers->>'x-pgmq-group', '_default_fifo_group')), msg_id);\n"
    );
}

async fn has_fifo_index(c: &tokio_postgres::Client, queue: &str) -> bool {
    c.query_one(
        "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'pgmq' AND indexname = $1)",
        &[&format!("rc_fifo_{queue}")],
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
    assert!(plan.contains("rc_fifo_jobs"), "{plan}");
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

/// Send `n` messages to `group` in one statement.
async fn send_many(c: &tokio_postgres::Client, n: i32, group: &str) {
    c.execute(
        "SELECT pgmq.send_batch('jobs', array_agg('{}'::jsonb), \
                array_agg(jsonb_build_object('x-pgmq-group', $2::text))) \
         FROM generate_series(1, $1) i",
        &[&n, &group],
    )
    .await
    .unwrap();
}

/// The most times any plan node that uses the queue's FIFO index ran, when `sql` is analysed
/// (in a transaction that is rolled back).
async fn fifo_index_loops(c: &mut tokio_postgres::Client, sql: &str) -> i64 {
    fn walk(node: &serde_json::Value, max: &mut i64) {
        if node["Index Name"] == "rc_fifo_jobs" {
            *max = (*max).max(node["Actual Loops"].as_i64().unwrap());
        }
        for child in node["Plans"].as_array().into_iter().flatten() {
            walk(child, max);
        }
    }
    let tx = c.transaction().await.unwrap();
    let plan: serde_json::Value = tx
        .query_one(&format!("EXPLAIN (ANALYZE, FORMAT JSON) {sql}"), &[])
        .await
        .unwrap()
        .get(0);
    tx.rollback().await.unwrap();
    let mut max = 0;
    walk(&plan[0]["Plan"], &mut max);
    max
}

#[tokio::test]
async fn a_backlog_behind_a_parked_head_is_not_walked_on_every_read() {
    let (_pg, mut c, q) = support::ready().await;
    send_many(&c, 5000, "parked").await;
    let head = q.read(&c, 3600).await.unwrap().unwrap();
    assert_eq!(head.fifo_group.as_deref(), Some("parked"));
    let other = q.send(&c, &json!({"n": 1}), "other").await.unwrap();
    c.batch_execute("ANALYZE pgmq.q_jobs").await.unwrap();
    let loops = fifo_index_loops(&mut c, &q.read_sql().replace("$1::integer", "30")).await;
    assert!(
        loops <= reliable_command::queue::READ_WALK,
        "the read probed the backlog {loops} times"
    );
    // past the walk's limit, the read still finds the other group's head
    let m = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!(m.msg_id, other);
    assert!(q.read(&c, 30).await.unwrap().is_none());
}

#[tokio::test]
async fn a_deep_queue_whose_heads_are_all_busy_reads_nothing_without_walking_it_all() {
    let (_pg, mut c, q) = support::ready().await;
    for g in ["a", "b", "c"] {
        send_many(&c, 2000, g).await;
    }
    for _ in 0..3 {
        q.read(&c, 3600).await.unwrap().unwrap();
    }
    c.batch_execute("ANALYZE pgmq.q_jobs").await.unwrap();
    let loops = fifo_index_loops(&mut c, &q.read_sql().replace("$1::integer", "30")).await;
    assert!(
        loops <= reliable_command::queue::READ_WALK,
        "the read probed {loops} messages"
    );
    assert!(q.read(&c, 30).await.unwrap().is_none());
}

#[tokio::test]
async fn a_queue_named_like_another_queues_index_works_in_either_order() {
    let (_pg, c, _q) = support::ready().await;
    for (first, second) in [("a", "a_fifo"), ("b_fifo", "b")] {
        for name in [first, second] {
            let q = Queue::new(name).unwrap();
            q.ensure(&c).await.unwrap();
            assert!(has_fifo_index(&c, name).await, "{name}");
            q.send(&c, &json!({"n": 1}), "g").await.unwrap();
            assert!(q.read(&c, 30).await.unwrap().is_some(), "{name}");
        }
    }
}

#[tokio::test]
async fn ensure_run_at_once_from_many_connections_succeeds_on_each() {
    let (pg, _c, _q) = support::ready().await;
    for round in 0..5 {
        let name = format!("race{round}");
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let c = pg.admin().await;
            let q = Queue::new(&name).unwrap();
            tasks.push(tokio::spawn(async move { q.ensure(&c).await }));
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
    }
}

/// How many times `pgmq.read_grouped_head` has run in the transaction so far.
async fn pgmq_reads(tx: &tokio_postgres::Transaction<'_>) -> i64 {
    tx.query_one(
        "SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_xact_user_functions \
         WHERE schemaname = 'pgmq' AND funcname = 'read_grouped_head'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

#[tokio::test]
async fn pgmq_reads_only_when_the_walk_saw_no_head_and_did_not_see_every_message() {
    let (_pg, mut c, q) = support::ready().await;
    c.batch_execute("SET track_functions = 'all'")
        .await
        .unwrap();
    send_many(&c, 500, "a").await;
    q.read(&c, 3600).await.unwrap().unwrap();
    // 499 visible messages, none a head: the walk saw them all, so pgmq would find none
    let tx = c.transaction().await.unwrap();
    assert!(q.read(&tx, 30).await.unwrap().is_none());
    assert_eq!(pgmq_reads(&tx).await, 0);
    tx.rollback().await.unwrap();
    // past the walk's limit, another group's head is pgmq's to find
    send_many(&c, 1000, "a").await;
    let other = q.send(&c, &json!({"n": 1}), "b").await.unwrap();
    let tx = c.transaction().await.unwrap();
    assert_eq!(q.read(&tx, 30).await.unwrap().unwrap().msg_id, other);
    assert_eq!(pgmq_reads(&tx).await, 1);
    tx.rollback().await.unwrap();
}

/// The oid of queue `jobs`'s FIFO index, if there is one.
async fn fifo_index_oid(c: &tokio_postgres::Client) -> Option<u32> {
    c.query_one("SELECT to_regclass('pgmq.rc_fifo_jobs')::oid", &[])
        .await
        .unwrap()
        .get(0)
}

/// What a failed (or still running) CREATE INDEX CONCURRENTLY looks like.
const INVALIDATE: &str = "UPDATE pg_index SET indisvalid = false \
                          WHERE indexrelid = 'pgmq.rc_fifo_jobs'::regclass";

#[tokio::test]
async fn ensure_leaves_an_invalid_fifo_index_to_the_dba() {
    let (_pg, c, q) = support::ready().await;
    c.batch_execute(INVALIDATE).await.unwrap();
    let before = fifo_index_oid(&c).await;
    q.ensure(&c).await.unwrap();
    assert_eq!(fifo_index_oid(&c).await, before);
    assert!(!q.has_fifo_index(&c).await.unwrap());
}

/// Run `ensure` on queue `jobs` from 16 connections at once, each opened in its own task, in
/// `rounds` rounds; `before` runs before each round.
async fn ensure_from_16_at_once(pg: &support::Pg, c: &tokio_postgres::Client, before: &str) {
    for _ in 0..10 {
        c.batch_execute(before).await.unwrap();
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let url = pg.url("postgres", "postgres");
            tasks.push(tokio::spawn(async move {
                let c = support::connect(&url).await;
                Queue::new("jobs").unwrap().ensure(&c).await
            }));
        }
        for t in tasks {
            t.await.unwrap().unwrap();
        }
    }
}

#[tokio::test]
async fn ensure_at_once_on_a_queue_without_its_index_succeeds_on_each() {
    let (pg, c, _q) = support::ready().await;
    ensure_from_16_at_once(&pg, &c, "DROP INDEX pgmq.rc_fifo_jobs").await;
    assert!(
        Queue::new("jobs")
            .unwrap()
            .has_fifo_index(&c)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn ensure_at_once_on_a_queue_with_an_invalid_index_succeeds_on_each_and_leaves_it() {
    let (pg, c, _q) = support::ready().await;
    c.batch_execute(INVALIDATE).await.unwrap();
    let before = fifo_index_oid(&c).await;
    ensure_from_16_at_once(&pg, &c, "SELECT 1").await;
    assert_eq!(fifo_index_oid(&c).await, before);
}

/// The most rows any plan node that scans the queue's primary key returned, when `sql` is
/// analysed (in a transaction that is rolled back).
async fn pkey_rows(c: &mut tokio_postgres::Client, sql: &str) -> i64 {
    fn walk(node: &serde_json::Value, max: &mut i64) {
        if node["Index Name"] == "q_jobs_pkey" {
            let rows =
                node["Actual Rows"].as_i64().unwrap() * node["Actual Loops"].as_i64().unwrap();
            *max = (*max).max(rows);
        }
        for child in node["Plans"].as_array().into_iter().flatten() {
            walk(child, max);
        }
    }
    let tx = c.transaction().await.unwrap();
    let plan: serde_json::Value = tx
        .query_one(&format!("EXPLAIN (ANALYZE, FORMAT JSON) {sql}"), &[])
        .await
        .unwrap()
        .get(0);
    tx.rollback().await.unwrap();
    let mut max = 0;
    walk(&plan[0]["Plan"], &mut max);
    max
}

#[tokio::test]
async fn a_read_with_free_heads_stops_at_the_first_one() {
    let (_pg, mut c, q) = support::ready().await;
    // 200 groups, 20 messages each, interleaved: every group's head is free
    c.batch_execute(
        "SELECT pgmq.send_batch('jobs', array_agg('{}'::jsonb), \
                array_agg(jsonb_build_object('x-pgmq-group', 'g' || (i % 200)))) \
         FROM generate_series(1, 4000) i; ANALYZE pgmq.q_jobs",
    )
    .await
    .unwrap();
    let sql = q.read_sql().replace("$1::integer", "30");
    assert!(fifo_index_loops(&mut c, &sql).await <= 1);
    let rows = pkey_rows(&mut c, &sql).await;
    assert!(rows <= 5, "the read scanned {rows} messages for one");
}

#[tokio::test]
async fn a_prepared_read_reads_as_read_does() {
    let (_pg, c, q) = support::ready().await;
    let a1 = q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    q.send(&c, &json!({"n": 2}), "a").await.unwrap();
    let b1 = q.send(&c, &json!({"n": 3}), "b").await.unwrap();
    let read = q.prepare_read(&c).await.unwrap();
    assert_eq!(
        q.read_prepared(&c, &read, 30)
            .await
            .unwrap()
            .unwrap()
            .msg_id,
        a1
    );
    assert_eq!(
        q.read_prepared(&c, &read, 30)
            .await
            .unwrap()
            .unwrap()
            .msg_id,
        b1
    );
    assert!(q.read_prepared(&c, &read, 30).await.unwrap().is_none());
}

#[tokio::test]
async fn a_parked_head_with_one_message_behind_it_does_not_send_reads_to_pgmq() {
    let (_pg, mut c, q) = support::ready().await;
    c.batch_execute("SET track_functions = 'all'")
        .await
        .unwrap();
    // group p: its head parked (hidden for an hour) and one message behind it
    q.send(&c, &json!({"n": 0}), "p").await.unwrap();
    q.read(&c, 3600).await.unwrap().unwrap();
    q.send(&c, &json!({"n": 1}), "p").await.unwrap();
    // more than READ_WALK messages sent and finished since: their ids are gone
    send_many(&c, 1500, "done").await;
    c.batch_execute("DELETE FROM pgmq.q_jobs WHERE headers->>'x-pgmq-group' = 'done'")
        .await
        .unwrap();
    let live = q.send(&c, &json!({"n": 2}), "live").await.unwrap();
    c.batch_execute("ANALYZE pgmq.q_jobs").await.unwrap();
    let tx = c.transaction().await.unwrap();
    assert_eq!(q.read(&tx, 30).await.unwrap().unwrap().msg_id, live);
    assert_eq!(pgmq_reads(&tx).await, 0);
    tx.rollback().await.unwrap();
}
