use fetchd_core::{
    queue::{NewJob, Queue},
    worker::{Outcome, Worker},
};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
#[tokio::test]
async fn persisted_http_retry_deadlines() {
    for (status, header, delay, segments) in [
        (429, "120", 120, 1),
        (503, "9999", 3600, 1),
        (500, "0", 5, 1),
        (502, "+7", 5, 1),
        (429, "120", 120, 4),
        (429, "", 5, 4),
        (503, "120", 120, 4),
        (404, "120", 0, 1),
    ] {
        let d = tempfile::tempdir().unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let db = d.path().join("queue.sqlite3");
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", l.local_addr().unwrap());
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = requests.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let counter = counter.clone();
                tokio::spawn(async move {
                    let mut h = Vec::new();
                    let mut b = [0];
                    while !h.ends_with(b"\r\n\r\n") {
                        if s.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        h.push(b[0]);
                    }
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let _=s.write_all(format!("HTTP/1.1 {status} Test\r\nRetry-After: {header}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await;
                });
            }
        });
        let mut q = Queue::open(&db).unwrap();
        let id = q
            .add(&NewJob {
                url,
                destination: d.path().join("payload").to_string_lossy().into_owned(),
                sha256: Some("0".repeat(64)),
                expected_size: Some(if segments > 1 {
                    512 * 1024 * 1024
                } else {
                    8 * 1024 * 1024
                }),
                priority: 0,
                idempotency_key: "retry-test".into(),
            })
            .unwrap();
        drop(q);
        let w = Worker::new(db.clone(), 60, Duration::from_secs(10))
            .unwrap()
            .with_max_attempts(3)
            .unwrap()
            .with_segments(segments)
            .unwrap();
        let outcome = w.run_once().await.unwrap();
        let mut q = Queue::open(&db).unwrap();
        let j = q.get(&id).unwrap().unwrap();
        if delay == 0 {
            assert_eq!(j.state, "FAILED");
            assert_eq!(outcome, Outcome::Failed(id));
        } else {
            assert_eq!(
                j.state, "RETRY_WAIT",
                "status {status} segments {segments} error {:?}",
                j.error
            );
            assert_eq!(outcome, Outcome::Controlled(id.clone()));
            let c = rusqlite::Connection::open(&db).unwrap();
            let remaining: i64 = c
                .query_row(
                    "SELECT updated_at-unixepoch() FROM jobs WHERE id=?1",
                    [&id],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                (delay - 2..=delay).contains(&remaining),
                "status {status} segments {segments} remaining {remaining}"
            );
            assert!(q.claim_leased(60).unwrap().is_none());
        }
        if segments > 1 {
            let count = requests.load(std::sync::atomic::Ordering::SeqCst);
            assert!((1..=segments).contains(&count), "request storm: {count}");
        }
        server.abort();
    }
}
