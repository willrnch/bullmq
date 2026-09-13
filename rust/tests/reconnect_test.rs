//! Tests for automatic reconnection after Redis connection loss.
//!
//! These route the client through `common::ReconnectProxy`, a small local
//! TCP proxy sitting in front of the real Redis instance. `proxy.cut()`
//! severs every open connection and refuses new ones (simulating a dropped
//! connection or a Redis restart); `proxy.restore()` lets the client
//! reconnect. This lets us exercise the `ConnectionManager` reconnect path
//! deterministically, without needing a real Redis outage.

mod common;

use bullmq::redis_connection::RedisConnection;
use bullmq::worker::{CancellationToken, ProcessorFn};
use bullmq::{
    Job, Queue, QueueEvent, QueueEvents, QueueEventsOptions, QueueOptions, Worker, WorkerOptions,
};
use common::{
    cleanup_queue, proxied_connection, redis_target_addr, test_connection, test_queue_name,
    ReconnectProxy,
};
use std::sync::Arc;
use std::time::Duration;

// ═══════════════════════════════════════════════════════════════════════════
// RedisConnection / ConnectionManager: low-level reconnect behavior
// ═══════════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn test_redis_connection_reconnects_after_drop() {
    let proxy = ReconnectProxy::start(redis_target_addr()).await;
    let conn = RedisConnection::new(&proxied_connection(&proxy))
        .await
        .expect("initial connect through proxy");

    conn.ping().await.expect("ping should succeed before cut");

    proxy.cut();

    // Give the in-flight/new connection a moment to actually fail once the
    // proxy has severed it. A bare ping() right after `cut()` can race the
    // teardown, so retry briefly rather than asserting on the very first try.
    let saw_failure = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if conn.ping().await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok();
    assert!(saw_failure, "ping should fail while the proxy is cut");

    proxy.restore();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if conn.ping().await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("connection should recover automatically once the proxy is restored");
}

// ═══════════════════════════════════════════════════════════════════════════
// Worker: stalled-check loop survives a transient connection error
// ═══════════════════════════════════════════════════════════════════════════

/// Regression test: the periodic stalled-check task must keep running after
/// a transient Redis error, not exit its loop permanently on the first one.
/// A worker that hits a connection blip during a stalled-check tick should
/// still recover stalled jobs on a later tick, once the connection heals.
#[tokio::test]
async fn test_stalled_check_survives_transient_connection_error() {
    let name = test_queue_name();
    let proxy = ReconnectProxy::start(redis_target_addr()).await;
    let conn_opts = proxied_connection(&proxy);

    let queue_opts = QueueOptions {
        connection: conn_opts.clone(),
        ..Default::default()
    };
    let queue = Queue::with_options(&name, queue_opts).await.unwrap();

    queue
        .add("test", serde_json::json!({"bar": "baz"}))
        .await
        .unwrap();

    // Worker 1: picks up the job but "stalls" (long processing, short lock).
    let processor1: ProcessorFn = Arc::new(|_job: Job, _token: CancellationToken| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(serde_json::Value::Null)
        })
    });

    let worker1_opts = WorkerOptions {
        connection: conn_opts.clone(),
        autorun: true,
        lock_duration: 500,
        stalled_interval: 100,
        ..Default::default()
    };
    let worker1 = Worker::with_options(&name, processor1, worker1_opts)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(300)).await;
    worker1.close(0).await.unwrap();

    // Worker 2 will detect and reprocess the stalled job, but first, cut the
    // connection so its earliest stalled-check ticks fail with a connection
    // error. That must not permanently stop the periodic task.
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let processor2: ProcessorFn = Arc::new(move |_job: Job, _token: CancellationToken| {
        let tx = tx.clone();
        Box::pin(async move {
            let _ = tx.send(()).await;
            Ok(serde_json::Value::Null)
        })
    });

    let worker2_opts = WorkerOptions {
        connection: conn_opts.clone(),
        autorun: true,
        stalled_interval: 100,
        // The blocking BZPOPMIN connection reconnects independently of the
        // one the stalled-check loop uses, so it can miss the wake-up marker
        // pushed when the job is re-queued. Keep the empty-queue re-poll
        // fast rather than relying on that wake-up, so the test isn't
        // coupled to the (default 5s) blocking-connection recovery timing.
        drain_delay: 1,
        // If the main driver's fetch happens to land during the cut window,
        // it backs off for `run_retry_delay` (default 15s) before retrying,
        // longer than this test waits. Keep that retry fast too, since we're
        // testing the stalled-check loop's resilience, not this backoff.
        run_retry_delay: 100,
        ..Default::default()
    };

    // Worker creation needs a live connection, so start it before cutting.
    let worker2 = Worker::with_options(&name, processor2, worker2_opts)
        .await
        .unwrap();

    // `ConnectionManager` absorbs brief outages transparently: a caller that
    // calls in while a reconnect is already under way just awaits that same
    // future rather than getting an error, so a short cut here would never
    // actually surface an `Err` to `check_stalled_jobs`. It would just
    // block silently and then succeed once the connection heals. To
    // genuinely exercise the error path (and so the `break` regression this
    // test targets), the outage must outlast `ConnectionManager`'s default
    // retry budget: 6 attempts, exponential backoff from 100ms with up to
    // 2x jitter per step (100,200,400,800,1600,3200ms nominal, up to double
    // that with jitter), a worst case around 12.6s. 15s comfortably clears
    // that, so the in-flight stalled-check call is guaranteed to observe a
    // real `Err` before the connection is restored.
    proxy.cut();
    tokio::time::sleep(Duration::from_secs(15)).await;
    proxy.restore();

    tokio::time::timeout(Duration::from_secs(20), rx.recv())
        .await
        .expect("timeout waiting for stalled job to be reprocessed")
        .expect("channel closed before stalled job was reprocessed");

    worker2.close(5000).await.unwrap();
    cleanup_queue(&queue).await;
}

// ═══════════════════════════════════════════════════════════════════════════
// QueueEvents: reconnects automatically, never permanently gives up
// ═══════════════════════════════════════════════════════════════════════════

/// Wait for the next `Added` event, returning its job id.
async fn wait_for_added(events: &QueueEvents, secs: u64) -> String {
    tokio::time::timeout(Duration::from_secs(secs), async {
        loop {
            match events.next_event().await {
                Some(entry) => {
                    if let QueueEvent::Added { job_id, .. } = entry.event {
                        return job_id;
                    }
                }
                None => panic!("QueueEvents closed before matching event"),
            }
        }
    })
    .await
    .expect("timed out waiting for an Added event")
}

/// `QueueEvents` has no `automatic_resubscription` option to reach for in the
/// first place: it never uses Redis pub/sub, it polls the events stream with
/// blocking `XREAD`. Reconnection is handled entirely by the same
/// `ConnectionManager` machinery `RedisConnection` uses everywhere else, so a
/// short outage should be absorbed transparently and events produced while
/// disconnected must still be delivered once the connection heals (the
/// consumer resumes `XREAD` from the last id it actually saw, not from `$`).
#[tokio::test]
async fn test_queue_events_reconnects_after_drop() {
    let name = test_queue_name();
    let proxy = ReconnectProxy::start(redis_target_addr()).await;

    // The producer uses a direct (unproxied) connection so `add` always
    // succeeds; only the QueueEvents consumer's connection is flaky here.
    let queue = Queue::with_options(
        &name,
        QueueOptions {
            connection: test_connection(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let events = QueueEvents::with_options(
        &name,
        QueueEventsOptions {
            connection: proxied_connection(&proxy),
            blocking_timeout: 500,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Let the consumer's first XREAD (starting from "$", i.e. "only new
    // entries") begin blocking before producing, so it can't miss the event.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let job1 = queue.add("job1", serde_json::json!({})).await.unwrap();
    assert_eq!(wait_for_added(&events, 5).await, job1.id());

    proxy.cut();
    let job2 = queue.add("job2", serde_json::json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    proxy.restore();

    let job2_id = job2.id().to_string();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match events.next_event().await {
                Some(entry) => {
                    if let QueueEvent::Added { job_id, .. } = entry.event {
                        if job_id == job2_id {
                            return;
                        }
                    }
                }
                None => panic!("QueueEvents closed before matching event"),
            }
        }
    })
    .await
    .expect("timeout waiting for the event produced during the outage");

    events.close().await;
    cleanup_queue(&queue).await;
}

/// Regression coverage for `consume`'s `while !closing` loop: on any read
/// error it logs a `QueueEvent::Error` and retries after a short sleep; it
/// never breaks out of the loop. This forces the outage past
/// `ConnectionManager`'s default retry budget (see the stalled-check test
/// above for the ~12.6s worst-case derivation) so at least one `XREAD`
/// genuinely errors, then verifies the listener still delivers the event
/// produced during the outage afterward rather than staying stuck.
#[tokio::test]
async fn test_queue_events_recovers_after_outage_exceeding_retry_budget() {
    let name = test_queue_name();
    let proxy = ReconnectProxy::start(redis_target_addr()).await;

    let queue = Queue::with_options(
        &name,
        QueueOptions {
            connection: test_connection(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let events = QueueEvents::with_options(
        &name,
        QueueEventsOptions {
            connection: proxied_connection(&proxy),
            blocking_timeout: 500,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(200)).await;

    // Baseline: confirm delivery works before breaking anything.
    let warmup = queue.add("warmup", serde_json::json!({})).await.unwrap();
    assert_eq!(wait_for_added(&events, 5).await, warmup.id());

    proxy.cut();
    let during_outage = queue
        .add("during-outage", serde_json::json!({}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(15)).await;
    proxy.restore();

    let during_outage_id = during_outage.id().to_string();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match events.next_event().await {
                Some(entry) => {
                    if let QueueEvent::Added { job_id, .. } = entry.event {
                        if job_id == during_outage_id {
                            return;
                        }
                    }
                }
                None => panic!("QueueEvents closed before matching event"),
            }
        }
    })
    .await
    .expect("timeout waiting for the event produced during the outage");

    events.close().await;
    cleanup_queue(&queue).await;
}
