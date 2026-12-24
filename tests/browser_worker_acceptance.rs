#[cfg(target_os = "macos")]
#[tokio::test]
#[ignore = "requires installed browser adapters"]
async fn browser_queue_real_adapters() {
    use fetchd_core::{
        queue::{NewJob, Queue},
        worker::{Outcome, Worker},
    };
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        dir.path(),
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let db = dir.path().join("queue.db");
    let mut q = Queue::open(&db).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut b = [0; 4096];
                let _ = s.read(&mut b).await;
                let _=s.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=test.bin\r\nContent-Length: 4194304\r\nConnection: close\r\n\r\n").await;
                for _ in 0..16 {
                    if s.write_all(&vec![120; 262144]).await.is_err() {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
            });
        }
    });
    for engine in ["webkit", "chromium"] {
        let dst = dir.path().join(format!("{engine}.bin"));
        let id = q
            .add_engine(
                &NewJob {
                    url: format!("http://{addr}/#test"),
                    destination: dst.to_string_lossy().into(),
                    sha256: Some(hex::encode(Sha256::digest(vec![120; 4194304]))),
                    expected_size: None,
                    priority: 0,
                    idempotency_key: engine.into(),
                },
                engine,
            )
            .unwrap();
        let w = Worker::new(db.clone(), 30, std::time::Duration::from_secs(30)).unwrap();
        let run = tokio::spawn(async move { w.run_once().await.unwrap() });
        let mut observed = false;
        while !run.is_finished() {
            let j = q.get(&id).unwrap().unwrap();
            observed |= j.downloaded > 0
                && j.total_bytes == Some(4194304)
                && j.bytes_per_second.is_some_and(|r| r > 0.0);
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        assert_eq!(run.await.unwrap(), Outcome::Completed(id.clone()));
        assert!(observed, "missing live telemetry {engine}");
        assert_eq!(std::fs::read(dst).unwrap(), vec![120; 4194304]);
        println!("{engine} QUEUE_PROGRESS_PASS");
    }
    for engine in ["webkit", "chromium"] {
        let dst = dir.path().join(format!("cancel-{engine}.bin"));
        let id = q
            .add_engine(
                &NewJob {
                    url: format!("http://{addr}/#cancel"),
                    destination: dst.to_string_lossy().into(),
                    sha256: None,
                    expected_size: None,
                    priority: 0,
                    idempotency_key: format!("cancel-{engine}"),
                },
                engine,
            )
            .unwrap();
        let w = Worker::new(db.clone(), 30, std::time::Duration::from_secs(30)).unwrap();
        let run = tokio::spawn(async move { w.run_once().await.unwrap() });
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                if q.get(&id).unwrap().unwrap().downloaded > 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        assert!(q.control(&id, "cancel", None).unwrap());
        assert_eq!(run.await.unwrap(), Outcome::Controlled(id.clone()));
        assert_eq!(q.get(&id).unwrap().unwrap().state, "CANCELLED");
        assert!(!dst.exists());
        assert!(!std::fs::read_dir(dir.path()).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".browser-")
        }));
        println!("{engine} CANCEL_PASS");
    }
    server.abort();
}

#[cfg(target_os = "macos")]
#[tokio::test]
#[ignore = "requires installed browser adapters"]
async fn browser_handoff_and_fallback() {
    use fetchd_core::{
        queue::{NewJob, Queue},
        worker::{Outcome, Worker},
    };
    use sha2::{Digest, Sha256};
    use std::{
        os::unix::fs::PermissionsExt,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = d.path().join("db");
    let mut q = Queue::open(&db).unwrap();
    let payload = Arc::new(vec![37u8; 8 * 1024 * 1024]);
    let count = Arc::new(AtomicUsize::new(0));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let (body, c) = (payload.clone(), count.clone());
    let server = tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let (b, c) = (body.clone(), c.clone());
            tokio::spawn(async move {
                let mut h = Vec::new();
                let mut x = [0];
                while !h.ends_with(b"\r\n\r\n") {
                    if s.read_exact(&mut x).await.is_err() {
                        return;
                    }
                    h.push(x[0]);
                }
                let h = String::from_utf8_lossy(&h).to_lowercase();
                let range = h.lines().find_map(|v| v.strip_prefix("range: bytes="));
                let supported = h.starts_with("get /range ")
                    || (h.starts_with("get /late-fallback ") && range == Some("0-0"));
                if let Some((a, z)) = range.and_then(|r| r.split_once('-')).filter(|_| supported) {
                    let a: usize = a.parse().unwrap();
                    let z: usize = z.parse().unwrap();
                    c.fetch_add(1, Ordering::Relaxed);
                    let _=s.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{z}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",b.len(),z-a+1).as_bytes()).await;
                    let _ = s.write_all(&b[a..=z]).await;
                } else {
                    let _=s.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=test.bin\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",b.len()).as_bytes()).await;
                    let _ = s.write_all(&b).await;
                }
            });
        }
    });
    for engine in ["chromium", "webkit"] {
        for path in ["range", "fallback", "late-fallback"] {
            let dst = d.path().join(format!("{engine}-{path}.bin"));
            let id = q
                .add_engine(
                    &NewJob {
                        url: format!("http://{addr}/{path}"),
                        destination: dst.to_string_lossy().into(),
                        sha256: Some(hex::encode(Sha256::digest(payload.as_slice()))),
                        expected_size: Some(payload.len() as i64),
                        priority: 0,
                        idempotency_key: format!("{engine}-{path}"),
                    },
                    engine,
                )
                .unwrap();
            let before = count.load(Ordering::Relaxed);
            let w = Worker::new(db.clone(), 30, Duration::from_secs(45))
                .unwrap()
                .with_segments(2)
                .unwrap();
            assert_eq!(w.run_once().await.unwrap(), Outcome::Completed(id));
            assert_eq!(std::fs::read(dst).unwrap(), *payload);
            assert_eq!(
                count.load(Ordering::Relaxed) - before,
                match path {
                    "range" => 3,
                    "late-fallback" => 1,
                    _ => 0,
                }
            );
            println!("{engine} {path} HYBRID_PASS");
        }
    }
    server.abort();
}

#[cfg(target_os = "macos")]
#[tokio::test]
#[ignore = "requires installed browser adapters"]
async fn fragment_and_blob_download() {
    use fetchd_core::{
        queue::{NewJob, Queue},
        worker::{Outcome, Worker},
    };
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        d.path(),
        <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700),
    )
    .unwrap();
    let db = d.path().join("db");
    let mut q = Queue::open(&db).unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let server = tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            tokio::spawn(async move {
                let mut b = [0; 4096];
                let n = s.read(&mut b).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&b[..n]);
                let body = if req.starts_with("GET /file ") {
                    "fragment-ok"
                } else if req.starts_with("GET /blob ") {
                    r#"<script>setTimeout(()=>{if(location.hash!=='#id=fixture&sig=test')return;let a=document.createElement('a');a.href=URL.createObjectURL(new Blob(['fragment-ok'],{type:'application/octet-stream'}));a.download='fixture.bin';document.body.append(a);a.click()},500)</script>"#
                } else {
                    r#"<script>setTimeout(()=>{if(location.hash==='#id=fixture&sig=test')location.href='/file'},500)</script>"#
                };
                let headers = if req.starts_with("GET /file ") {
                    "Content-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=fixture.bin\r\n"
                } else {
                    "Content-Type: text/html\r\n"
                };
                let _=s.write_all(format!("HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await;
            });
        }
    });
    for engine in ["chromium", "webkit"] {
        for path in ["redirect", "blob"] {
            let dst = d.path().join(format!("{engine}-{path}.bin"));
            let id = q
                .add_engine(
                    &NewJob {
                        url: format!("http://{addr}/{path}#id=fixture&sig=test"),
                        destination: dst.to_string_lossy().into(),
                        sha256: Some(hex::encode(Sha256::digest(b"fragment-ok"))),
                        expected_size: Some(11),
                        priority: 0,
                        idempotency_key: format!("{engine}-{path}"),
                    },
                    engine,
                )
                .unwrap();
            let w = Worker::new(db.clone(), 30, std::time::Duration::from_secs(20)).unwrap();
            assert_eq!(
                w.run_once().await.unwrap(),
                Outcome::Completed(id),
                "{engine} {path}"
            );
            assert_eq!(std::fs::read(dst).unwrap(), b"fragment-ok");
            println!("{engine} {path} FRAGMENT_PASS");
        }
    }
    server.abort();
}
