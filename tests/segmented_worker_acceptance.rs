use fetchd_core::{
    queue::{NewJob, Queue},
    worker::{Outcome, Worker},
};
use sha2::{Digest, Sha256};
use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
#[tokio::test]
async fn worker_segmented_completion() {
    let body = Arc::new(vec![42u8; 8 * 1024 * 1024]);
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", l.local_addr().unwrap());
    let payload = body.clone();
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let (mut s, _) = l.accept().await.unwrap();
            let body = payload.clone();
            tasks.spawn(async move{
 let mut h=Vec::new();let mut b=[0u8;1];
 while !h.ends_with(b"\r\n\r\n"){s.read_exact(&mut b).await.unwrap();h.push(b[0]);}
 let h=String::from_utf8(h).unwrap().to_lowercase();
 let (a,z)=h.lines().find_map(|v|v.strip_prefix("range: bytes=")).unwrap().split_once('-').unwrap();
 let a:usize=a.parse().unwrap();let z:usize=z.parse().unwrap();
 s.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{z}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len(),z-a+1).as_bytes()).await.unwrap();
 s.write_all(&body[a..=z]).await.unwrap();
 });
        }
        while let Some(r) = tasks.join_next().await {
            r.unwrap();
        }
    });
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = d.path().join("queue.sqlite3");
    let out = d.path().join("model");
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url,
            destination: out.to_string_lossy().into_owned(),
            sha256: Some(hex::encode(Sha256::digest(body.as_slice()))),
            expected_size: Some(body.len() as i64),
            priority: 0,
            idempotency_key: "segmented-worker".into(),
        })
        .unwrap();
    let w = Worker::new(db, 30, Duration::from_secs(20))
        .unwrap()
        .with_segments(4)
        .unwrap();
    assert_eq!(w.run_once().await.unwrap(), Outcome::Completed(id.clone()));
    let j = q.get(&id).unwrap().unwrap();
    assert_eq!(j.state, "COMPLETED");
    assert_eq!(j.downloaded, body.len() as i64);
    assert_eq!(std::fs::read(out).unwrap(), *body);
    server.await.unwrap();
}

#[tokio::test]
async fn worker_range_fallback() {
    let body = Arc::new(vec![42u8; 8 * 1024 * 1024]);
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", l.local_addr().unwrap());
    let payload = body.clone();
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let body = payload.clone();
            tasks.spawn(async move {
                let mut h = Vec::new();
                let mut b = [0u8; 1];
                while !h.ends_with(b"\r\n\r\n") {
                    s.read_exact(&mut b).await.unwrap();
                    h.push(b[0]);
                }
                let h = String::from_utf8(h).unwrap().to_lowercase();
                let ranged = h.lines().any(|v| v.starts_with("range:"));
                s.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
                if !ranged {
                    s.write_all(&body).await.unwrap();
                }
            });
        }
    });
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = d.path().join("queue.sqlite3");
    let out = d.path().join("model");
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url,
            destination: out.to_string_lossy().into_owned(),
            sha256: Some(hex::encode(Sha256::digest(body.as_slice()))),
            expected_size: Some(body.len() as i64),
            priority: 0,
            idempotency_key: "segmented-worker".into(),
        })
        .unwrap();
    let w = Worker::new(db, 30, Duration::from_secs(20))
        .unwrap()
        .with_segments(4)
        .unwrap();
    assert_eq!(w.run_once().await.unwrap(), Outcome::Completed(id.clone()));
    let j = q.get(&id).unwrap().unwrap();
    assert_eq!(j.state, "COMPLETED");
    assert_eq!(j.downloaded, body.len() as i64);
    assert_eq!(std::fs::read(out).unwrap(), *body);
    server.abort();
}

#[tokio::test]
async fn interrupted_block_retry_preserves_verified_blocks() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let body = Arc::new(vec![71u8; 64 * 1024 * 1024]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", listener.local_addr().unwrap());
    let fail = Arc::new(AtomicBool::new(true));
    let sent = Arc::new(AtomicU64::new(0));
    let (payload, fault, bytes) = (body.clone(), fail.clone(), sent.clone());
    let server = tokio::spawn(async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            let (b, f, n) = (payload.clone(), fault.clone(), bytes.clone());
            tokio::spawn(async move {
                let mut h = Vec::new();
                let mut x = [0];
                while !h.ends_with(b"\r\n\r\n") {
                    if s.read_exact(&mut x).await.is_err() {
                        return;
                    }
                    h.push(x[0]);
                }
                let h = String::from_utf8(h).unwrap().to_lowercase();
                let (a, z) = h
                    .lines()
                    .find_map(|v| v.strip_prefix("range: bytes="))
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let a: usize = a.parse().unwrap();
                let z: usize = z.parse().unwrap();
                if f.load(Ordering::Relaxed) && a == 0 {
                    s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                    return;
                }
                s.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{z}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",b.len(),z-a+1).as_bytes()).await.unwrap();
                s.write_all(&b[a..=z]).await.unwrap();
                n.fetch_add((z - a + 1) as u64, Ordering::Relaxed);
            });
        }
    });
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = d.path().join("queue.sqlite3");
    let out = d.path().join("model");
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url,
            destination: out.to_string_lossy().into_owned(),
            sha256: Some(hex::encode(Sha256::digest(body.as_slice()))),
            expected_size: Some(body.len() as i64),
            priority: 0,
            idempotency_key: "retry-blocks".into(),
        })
        .unwrap();
    let w = Worker::new(db.clone(), 30, Duration::from_secs(30))
        .unwrap()
        .with_max_attempts(5)
        .unwrap()
        .with_segments(2)
        .unwrap();
    assert_eq!(w.run_once().await.unwrap(), Outcome::Controlled(id.clone()));
    assert_eq!(q.get(&id).unwrap().unwrap().state, "RETRY_WAIT");
    assert_eq!(
        q.get(&id).unwrap().unwrap().error.as_deref(),
        Some("HTTP 503")
    );
    assert_eq!(sent.load(Ordering::Relaxed), 48 * 1024 * 1024);
    fail.store(false, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(6)).await;
    let resumed = Worker::new(db, 30, Duration::from_secs(30))
        .unwrap()
        .with_max_attempts(5)
        .unwrap()
        .with_segments(8)
        .unwrap();
    assert_eq!(resumed.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(sent.load(Ordering::Relaxed), 64 * 1024 * 1024);
    assert_eq!(std::fs::read(out).unwrap(), *body);
    server.abort();
}

#[tokio::test]
async fn truncated_body_retry_preserves_verified_blocks() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let body = Arc::new(vec![71u8; 64 * 1024 * 1024]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", listener.local_addr().unwrap());
    let fail = Arc::new(AtomicBool::new(true));
    let sent = Arc::new(AtomicU64::new(0));
    let (payload, fault, bytes) = (body.clone(), fail.clone(), sent.clone());
    let server = tokio::spawn(async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            let (b, f, n) = (payload.clone(), fault.clone(), bytes.clone());
            tokio::spawn(async move {
                let mut h = Vec::new();
                let mut x = [0];
                while !h.ends_with(b"\r\n\r\n") {
                    if s.read_exact(&mut x).await.is_err() {
                        return;
                    }
                    h.push(x[0]);
                }
                let h = String::from_utf8(h).unwrap().to_lowercase();
                let (a, z) = h
                    .lines()
                    .find_map(|v| v.strip_prefix("range: bytes="))
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let a: usize = a.parse().unwrap();
                let z: usize = z.parse().unwrap();
                s.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{z}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",b.len(),z-a+1).as_bytes()).await.unwrap();
                if f.load(Ordering::Relaxed) && a == 0 {
                    s.write_all(&b[a..a + 1024 * 1024]).await.unwrap();
                    n.fetch_add(1024 * 1024, Ordering::Relaxed);
                    return;
                }
                s.write_all(&b[a..=z]).await.unwrap();
                n.fetch_add((z - a + 1) as u64, Ordering::Relaxed);
            });
        }
    });
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = d.path().join("queue.sqlite3");
    let out = d.path().join("model");
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url,
            destination: out.to_string_lossy().into_owned(),
            sha256: Some(hex::encode(Sha256::digest(body.as_slice()))),
            expected_size: Some(body.len() as i64),
            priority: 0,
            idempotency_key: "retry-truncated".into(),
        })
        .unwrap();
    let w = Worker::new(db, 30, Duration::from_secs(30))
        .unwrap()
        .with_max_attempts(5)
        .unwrap()
        .with_segments(2)
        .unwrap();
    assert_eq!(w.run_once().await.unwrap(), Outcome::Controlled(id.clone()));
    assert_eq!(q.get(&id).unwrap().unwrap().state, "RETRY_WAIT");
    assert_eq!(sent.load(Ordering::Relaxed), 49 * 1024 * 1024);
    fail.store(false, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(w.run_once().await.unwrap(), Outcome::Completed(id));
    assert_eq!(sent.load(Ordering::Relaxed), 65 * 1024 * 1024);
    assert_eq!(std::fs::read(out).unwrap(), *body);
    server.abort();
}
