use fetchd_core::transport::download;
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[tokio::test]
async fn complete_partial_requires_matching_range_and_digest() {
    for (valid_digest, valid_range) in [(true, true), (false, true), (true, false)] {
        let d = tempfile::tempdir().unwrap();
        let dst = d.path().join("payload");
        let part = d.path().join("payload.part");
        let payload = b"complete fixture";
        std::fs::write(&part, payload).unwrap();
        let digest = if valid_digest {
            hex::encode(Sha256::digest(payload))
        } else {
            "0".repeat(64)
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", listener.local_addr().unwrap());
        let total = payload.len() + usize::from(!valid_range);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
                assert!(request.len() < 16384);
            }
            let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
            assert!(request.contains(&format!("range: bytes={}-", payload.len())));
            socket.write_all(format!(
                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            ).as_bytes()).await.unwrap();
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            download(url, dst.clone(), Some(digest), None, 1),
        )
        .await
        .unwrap();
        server.await.unwrap();
        if valid_digest && valid_range {
            result.unwrap();
            assert_eq!(std::fs::read(&dst).unwrap(), payload);
            assert!(!part.exists());
        } else {
            assert!(result.is_err());
            assert!(!dst.exists());
            assert!(part.exists());
        }
    }
}
