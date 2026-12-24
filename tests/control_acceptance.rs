use fetchd_core::{
    queue::{NewJob, Queue},
    recovery::recover,
    worker::{Outcome, Worker},
};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
fn fixture(url: String, body: &[u8]) -> (TempDir, String) {
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        d.path(),
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let mut q = Queue::open(&d.path().join("db")).unwrap();
    let id = q
        .add(&NewJob {
            url,
            destination: d.path().join("file").to_string_lossy().into_owned(),
            sha256: Some(hex::encode(Sha256::digest(body))),
            expected_size: Some(body.len() as i64),
            priority: 0,
            idempotency_key: "control".into(),
        })
        .unwrap();
    (d, id)
}
async fn request(s: &mut tokio::net::TcpStream) -> String {
    let mut b = Vec::new();
    let mut c = [0; 1];
    while s.read(&mut c).await.unwrap() > 0 {
        b.push(c[0]);
        if b.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    String::from_utf8_lossy(&b).into_owned()
}
#[tokio::test]
async fn active_pause_resume_and_cancel() {
    for action in ["pause", "cancel"] {
        let body = vec![42u8; 2 * 1024 * 1024];
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (d, id) = fixture(format!("http://{}/file", l.local_addr().unwrap()), &body);
        let db = d.path().join("db");
        let q = Queue::open(&db).unwrap();
        let w = Worker::new(db.clone(), 60, Duration::from_secs(10)).unwrap();
        let task = tokio::spawn(async move { w.run_once().await });
        let (mut s, _) = l.accept().await.unwrap();
        request(&mut s).await;
        s.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        s.write_all(&body[..1024 * 1024]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(q.control(&id, action, None).unwrap());
        let _ = s.write_all(&body[1024 * 1024..]).await;
        drop(s);
        assert_eq!(
            task.await.unwrap().unwrap(),
            Outcome::Controlled(id.clone())
        );
        assert!(!d.path().join("file").exists());
        assert_eq!(
            q.get(&id).unwrap().unwrap().state,
            if action == "pause" {
                "PAUSED"
            } else {
                "CANCELLED"
            }
        );
        if action == "pause" {
            assert!(q.control(&id, "resume", None).unwrap());
            let offset = std::fs::metadata(d.path().join("file.part")).unwrap().len() as usize;
            let w = Worker::new(db, 60, Duration::from_secs(10)).unwrap();
            let task = tokio::spawn(async move { w.run_once().await });
            if offset < body.len() {
                let (mut s, _) = l.accept().await.unwrap();
                let req = request(&mut s).await;
                assert!(
                    req.to_lowercase()
                        .contains(&format!("range: bytes={offset}-"))
                );
                s.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: close\r\n\r\n",body.len()-offset,offset,body.len()-1,body.len()).as_bytes()).await.unwrap();
                s.write_all(&body[offset..]).await.unwrap();
            }
            assert_eq!(task.await.unwrap().unwrap(), Outcome::Completed(id.clone()));
            assert_eq!(std::fs::read(d.path().join("file")).unwrap(), body);
        }
    }
}
#[tokio::test]
async fn retry_backoff_and_limit() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (d, id) = fixture(format!("http://{}/file", l.local_addr().unwrap()), b"abc");
    let db = d.path().join("db");
    let q = Queue::open(&db).unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut s, _) = l.accept().await.unwrap();
            request(&mut s).await;
            s.write_all(
                b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        }
    });
    let w = Worker::new(db.clone(), 60, Duration::from_secs(10))
        .unwrap()
        .with_max_attempts(2)
        .unwrap();
    assert_eq!(w.run_once().await.unwrap(), Outcome::Controlled(id.clone()));
    assert_eq!(q.get(&id).unwrap().unwrap().state, "RETRY_WAIT");
    assert!(q.control(&id, "priority", Some(10)).unwrap());
    assert_eq!(w.run_once().await.unwrap(), Outcome::Idle);
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "UPDATE jobs SET updated_at=unixepoch()-1 WHERE id=?1",
            [&id],
        )
        .unwrap();
    assert_eq!(w.run_once().await.unwrap(), Outcome::Failed(id.clone()));
    assert_eq!(q.get(&id).unwrap().unwrap().attempts, 2);
    assert!(q.control(&id, "retry", None).unwrap());
    assert_eq!(q.get(&id).unwrap().unwrap().attempts, 0);
    server.await.unwrap();
}
#[test]
fn expired_control_reconciles() {
    for action in ["pause", "cancel"] {
        let (d, id) = fixture("http://127.0.0.1:1/file".into(), b"abc");
        let db = d.path().join("db");
        let mut q = Queue::open(&db).unwrap();
        q.claim_leased(60).unwrap().unwrap();
        assert!(q.control(&id, action, None).unwrap());
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute("UPDATE worker_leases SET expires_at=unixepoch()-1", [])
            .unwrap();
        recover(&db, 5).unwrap();
        assert_eq!(
            q.get(&id).unwrap().unwrap().state,
            if action == "pause" {
                "PAUSED"
            } else {
                "CANCELLED"
            }
        );
    }
}

#[tokio::test]
async fn pause_stalled_network() {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (d, id) = fixture(format!("http://{}/file", l.local_addr().unwrap()), b"abc");
    let db = d.path().join("db");
    let q = Queue::open(&db).unwrap();
    let w = Worker::new(db, 60, Duration::from_secs(10)).unwrap();
    let task = tokio::spawn(async move { w.run_once().await });
    let (mut socket, _) = l.accept().await.unwrap();
    request(&mut socket).await;
    assert!(q.control(&id, "pause", None).unwrap());
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Outcome::Controlled(id.clone())
    );
    assert_eq!(q.get(&id).unwrap().unwrap().state, "PAUSED");
}

#[test]
fn idle_cancel_reclaims_only_attempted_partials() {
    let (d, id) = fixture("http://127.0.0.1:9/file".into(), b"abc");
    let mut q = Queue::open(&d.path().join("db")).unwrap();
    let job = q.claim_leased(60).unwrap().unwrap();
    assert_eq!(job.id, id);
    assert!(q.control(&id, "pause", None).unwrap());
    // Simulate an interrupted worker and let recovery settle its pause.
    let conn = rusqlite::Connection::open(d.path().join("db")).unwrap();
    conn.execute("UPDATE worker_leases SET expires_at=0", [])
        .unwrap();
    for name in [
        "file.part",
        "file.segments.part",
        "file.segments.json",
        "unrelated.part",
    ] {
        std::fs::write(d.path().join(name), b"abc").unwrap();
    }
    recover(&d.path().join("db"), 5).unwrap();
    assert_eq!(q.get(&id).unwrap().unwrap().state, "PAUSED");
    assert!(q.control(&id, "cancel", None).unwrap());
    for name in ["file.part", "file.segments.part", "file.segments.json"] {
        assert!(!d.path().join(name).exists());
    }
    assert!(d.path().join("unrelated.part").exists());
}
