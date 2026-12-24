use fetchd_core::segments::{download, ranges};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
#[test]
fn partition() {
    assert_eq!(ranges(10, 3).unwrap(), vec![(0, 3), (4, 7), (8, 9)]);
    assert_eq!(ranges(2, 16).unwrap(), vec![(0, 0), (1, 1)]);
    assert!(ranges(0, 4).is_err());
}
#[tokio::test]
async fn parallel_verified() {
    let body = b"abcdefghijklmno";
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", l.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut s, _) = l.accept().await.unwrap();
            tokio::spawn(async move {
                let mut b = Vec::new();
                let mut c = [0; 1];
                while s.read(&mut c).await.unwrap() > 0 {
                    b.push(c[0]);
                    if b.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let text = String::from_utf8(b).unwrap().to_lowercase();
                let range = text
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="))
                    .unwrap();
                let (a, z) = range.split_once('-').unwrap();
                let a: usize = a.parse().unwrap();
                let z: usize = z.parse().unwrap();
                s.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{z}/15\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",z-a+1).as_bytes()).await.unwrap();
                s.write_all(&body[a..=z]).await.unwrap();
            });
        }
    });
    let d = tempfile::tempdir().unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let out = d.path().join("model");
    download(&url, &out, &hex::encode(Sha256::digest(body)), 15, 3)
        .await
        .unwrap();
    assert_eq!(std::fs::read(out).unwrap(), body);
    server.await.unwrap();
}

#[tokio::test]
async fn controlled_stalled_segment() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", l.local_addr().unwrap());
    let stop = AtomicBool::new(false);
    let gate = |_: bool| -> anyhow::Result<()> {
        anyhow::ensure!(!stop.load(Ordering::Relaxed), "control requested");
        Ok(())
    };
    let d = tempfile::tempdir().unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let out = d.path().join("model");
    let server = tokio::spawn(async move {
        let (_s, _) = l.accept().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    });
    let sha = "a".repeat(64);
    let f = fetchd_core::segments::download_controlled(&url, &out, &sha, 1024, 1, &gate);
    let (result, ()) = tokio::join!(
        tokio::time::timeout(std::time::Duration::from_secs(2), f),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(350)).await;
            stop.store(true, Ordering::Relaxed);
        }
    );
    assert!(result.unwrap().is_err());
    assert!(!out.exists());
    server.abort();
}
