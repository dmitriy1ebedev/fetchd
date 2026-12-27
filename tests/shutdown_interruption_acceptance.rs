use fetchd_core::{
    queue::{NewJob, Queue},
    recovery::recover,
    worker::{Outcome, Worker},
};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::watch,
    time::{sleep, timeout},
};

fn state() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

fn add_job(q: &mut Queue, addr: std::net::SocketAddr, dir: &std::path::Path) -> String {
    q.add(&NewJob {
        url: format!("http://{addr}/payload"),
        destination: dir.join("payload").to_string_lossy().into_owned(),
        sha256: Some(hex::encode(Sha256::digest(b"fetchd-interruption-fixture"))),
        expected_size: Some(27),
        priority: 0,
        idempotency_key: "interruption-fixture".into(),
    })
    .unwrap()
}

#[tokio::test]
async fn repeated_shutdowns_refund_attempts_and_allow_completion() {
    timeout(Duration::from_secs(45), async {
        let dir = state();
        let db = dir.path().join("queue.sqlite3");
        let (allow_tx, allow_rx) = watch::channel(false);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = b"fetchd-interruption-fixture".to_vec();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let body = body.clone();
                let mut allow = allow_rx.clone();
                tokio::spawn(async move {
                    let mut header = Vec::new();
                    let mut byte = [0];
                    while !header.ends_with(b"\r\n\r\n") {
                        if socket.read_exact(&mut byte).await.is_err() || header.len() > 16384 {
                            return;
                        }
                        header.push(byte[0]);
                    }
                    if allow.wait_for(|v| *v).await.is_err() {
                        return;
                    }
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    if socket.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = socket.write_all(&body).await;
                });
            }
        });

        let mut q = Queue::open(&db).unwrap();
        let id = add_job(&mut q, addr, dir.path());
        let max_attempts = 5;
        for cycle in 0..6 {
            let (tx, rx) = watch::channel(false);
            let worker = Worker::new(db.clone(), 60, Duration::from_secs(20))
                .unwrap()
                .with_max_attempts(max_attempts)
                .unwrap()
                .with_shutdown(rx);
            let task = tokio::spawn(async move { worker.run_once().await });
            loop {
                if q.get(&id).unwrap().unwrap().state == "RUNNING" {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
            tx.send(true).unwrap();
            let outcome = timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                outcome.unwrap(),
                Outcome::Interrupted(id.clone()),
                "cycle {cycle}"
            );
            let report = recover(&db, max_attempts).unwrap();
            assert_eq!(report.requeued, 1, "cycle {cycle}");
            assert_eq!(report.failed, 0, "cycle {cycle}");
            let job = q.get(&id).unwrap().unwrap();
            assert_eq!(job.state, "QUEUED", "cycle {cycle}");
            assert_eq!(job.attempts, 0, "cycle {cycle}: interrupted claim refunded");
            assert_eq!(job.error.as_deref(), Some("Interrupted by shutdown"));
        }
        allow_tx.send(true).unwrap();
        let worker = Worker::new(db.clone(), 60, Duration::from_secs(20))
            .unwrap()
            .with_max_attempts(max_attempts)
            .unwrap();
        let outcome = timeout(Duration::from_secs(10), worker.run_once())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(outcome, Outcome::Completed(id.clone()));
        assert_eq!(q.get(&id).unwrap().unwrap().attempts, 1);
        assert_eq!(
            fs::read(dir.path().join("payload")).unwrap(),
            b"fetchd-interruption-fixture"
        );
        server.abort();
    })
    .await
    .expect("interruption acceptance deadline");
}

#[test]
fn expire_shutdown_leases_refunds_attempts() {
    let dir = state();
    let db = dir.path().join("queue.sqlite3");
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url: "http://127.0.0.1:1/payload".into(),
            destination: dir.path().join("payload").to_string_lossy().into_owned(),
            sha256: None,
            expected_size: None,
            priority: 0,
            idempotency_key: "shutdown-expire".into(),
        })
        .unwrap();
    assert!(q.claim_leased(60).unwrap().is_some());
    assert_eq!(q.get(&id).unwrap().unwrap().attempts, 1);
    Queue::open(&db).unwrap().expire_shutdown_leases().unwrap();
    let report = recover(&db, 1).unwrap();
    assert_eq!(report.requeued, 1);
    assert_eq!(
        report.failed, 0,
        "shutdown expiry must not exhaust attempts"
    );
    let job = q.get(&id).unwrap().unwrap();
    assert_eq!(job.state, "QUEUED");
    assert_eq!(job.attempts, 0);
    assert_eq!(job.error.as_deref(), Some("Interrupted by shutdown"));
}

#[test]
fn natural_lease_expiry_still_consumes_attempt() {
    let dir = state();
    let db = dir.path().join("queue.sqlite3");
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url: "http://127.0.0.1:1/payload".into(),
            destination: dir.path().join("payload").to_string_lossy().into_owned(),
            sha256: None,
            expected_size: None,
            priority: 0,
            idempotency_key: "natural-expire".into(),
        })
        .unwrap();
    assert!(q.claim_leased(60).unwrap().is_some());
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute("UPDATE worker_leases SET expires_at=unixepoch()-1", [])
        .unwrap();
    let report = recover(&db, 1).unwrap();
    assert_eq!(report.failed, 1);
    assert_eq!(report.requeued, 0);
    let job = q.get(&id).unwrap().unwrap();
    assert_eq!(job.state, "FAILED");
    assert_eq!(job.attempts, 1);
}
