mod support;

use reliable_command::tsq::{self, CancelError};
use reliable_command::worker;
use serde_json::json;
use support::Script;

/// Queue `body` and `{"n": 2}` in group "a", run until idle: `body` is parked. Its entry's id.
async fn parked(
    c: &mut tokio_postgres::Client,
    q: &reliable_command::queue::Queue,
    h: &Script,
    body: serde_json::Value,
) -> i64 {
    q.send(&*c, &body, "a").await.unwrap();
    q.send(&*c, &json!({"n": 2}), "a").await.unwrap();
    while worker::run_once(c, q, h, &support::cfg()).await.unwrap() {}
    tsq::list(&*c, q).await.unwrap()[0].id
}

#[tokio::test]
async fn an_entry_shows_its_group_and_when_it_failed() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    parked(&mut c, &q, &h, json!({"n": 1, "permanent": true})).await;
    let item = &tsq::list(&c, &q).await.unwrap()[0];
    assert_eq!(item.fifo_group.as_deref(), Some("a"));
    assert_eq!(item.message, json!({"n": 1, "permanent": true}));
    assert!(
        item.failed_at.ends_with('Z') && item.failed_at.len() == 27,
        "{}",
        item.failed_at
    );
}

#[tokio::test]
async fn retry_runs_the_message_again_before_the_rest_of_its_group() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    // fails its 3 attempts, then once more after the operator's retry
    q.send(&c, &json!({"n": 1, "transient": 4}), "a")
        .await
        .unwrap();
    q.send(&c, &json!({"n": 2}), "a").await.unwrap();
    for _ in 0..3 {
        while worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
        {}
        support::expire_waits(&c).await;
    }
    let id = tsq::list(&c, &q).await.unwrap()[0].id;
    assert!(tsq::retry(&mut c, &q, id).await.unwrap());
    assert!(!tsq::retry(&mut c, &q, id).await.unwrap());
    // its fresh attempts: the first fails and is retried, the second succeeds
    for _ in 0..2 {
        while worker::run_once(&mut c, &q, &h, &support::cfg())
            .await
            .unwrap()
        {}
        support::expire_waits(&c).await;
    }
    assert_eq!(support::done(&c).await, [1, 2]);
    assert!(tsq::list(&c, &q).await.unwrap().is_empty());
}

#[tokio::test]
async fn cancel_records_it_deletes_the_message_and_its_group_goes_on() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    let id = parked(&mut c, &q, &h, json!({"n": 1, "permanent": true})).await;
    assert!(tsq::cancel(&mut c, &q, id, "not wanted", &h).await.unwrap());
    assert!(!tsq::cancel(&mut c, &q, id, "again", &h).await.unwrap());
    let cancelled: Vec<i32> = c
        .query("SELECT n FROM cancelled", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(cancelled, [1]);
    while worker::run_once(&mut c, &q, &h, &support::cfg())
        .await
        .unwrap()
    {}
    assert_eq!(support::done(&c).await, [2]);
    let note: String = c
        .query_one("SELECT note FROM reliable.tsq WHERE id = $1", &[&id])
        .await
        .unwrap()
        .get(0);
    assert_eq!(note, "not wanted");
}

#[tokio::test]
async fn a_refused_cancel_changes_nothing() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    let body = json!({"n": 1, "permanent": true, "refuse_cancel": true});
    let id = parked(&mut c, &q, &h, body).await;
    let err = tsq::cancel(&mut c, &q, id, "x", &h).await.unwrap_err();
    assert!(matches!(err, CancelError::Handler(m) if m == "refused"));
    assert_eq!(tsq::list(&c, &q).await.unwrap().len(), 1);
    assert_eq!(support::queued(&c).await, 2);
}

#[tokio::test]
async fn a_stale_worker_cannot_park_a_message() {
    let (_pg, mut c, q) = support::ready().await;
    q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    let stale = q.read(&c, 30).await.unwrap().unwrap();
    support::expire_hiding(&c).await;
    let current = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!(tsq::put(&mut c, &q, &stale, "late").await.unwrap(), None);
    assert!(tsq::list(&c, &q).await.unwrap().is_empty());
    assert!(
        tsq::put(&mut c, &q, &current, "now")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn after_an_operator_retry_a_stale_worker_still_changes_nothing() {
    let (_pg, mut c, q) = support::ready().await;
    q.send(&c, &json!({"n": 1}), "a").await.unwrap();
    q.send(&c, &json!({"n": 2}), "a").await.unwrap();
    let stale = q.read(&c, 30).await.unwrap().unwrap();
    support::expire_hiding(&c).await;
    let parker = q.read(&c, 30).await.unwrap().unwrap();
    let id = tsq::put(&mut c, &q, &parker, "permanent")
        .await
        .unwrap()
        .unwrap();
    assert!(tsq::retry(&mut c, &q, id).await.unwrap());
    let current = q.read(&c, 30).await.unwrap().unwrap();
    assert_eq!((current.read_ct, current.attempt), (3, 1));
    // the worker whose lease expired before the retry wakes up
    assert!(!q.delete(&c, &stale).await.unwrap());
    assert!(!q.hide(&c, &stale, 0).await.unwrap());
    assert_eq!(tsq::put(&mut c, &q, &stale, "late").await.unwrap(), None);
    // the group's next message still waits for the current one
    assert_eq!(q.read(&c, 30).await.unwrap(), None);
    assert!(q.delete(&c, &current).await.unwrap());
}

#[tokio::test]
async fn retry_and_cancel_act_only_on_a_parked_message() {
    let (_pg, mut c, q) = support::ready().await;
    let h = Script::default();
    let id = parked(&mut c, &q, &h, json!({"n": 1, "permanent": true})).await;
    // the message is no longer parked (here: made visible by hand)
    support::expire_hiding(&c).await;
    assert!(!tsq::retry(&mut c, &q, id).await.unwrap());
    assert!(!tsq::cancel(&mut c, &q, id, "x", &h).await.unwrap());
    assert_eq!(tsq::list(&c, &q).await.unwrap().len(), 1);
    let cancelled: i64 = c
        .query_one("SELECT count(*) FROM cancelled", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(cancelled, 0);
}
