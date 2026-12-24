use fetchd_core::{
    queue::{NewJob, Queue},
    worker::{Outcome, Worker},
};

use sha2::{Digest, Sha256};
use std::time::Duration;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn server(body: Vec<u8>, status: u16) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let address = listener.local_addr().unwrap();

    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();

        let mut request = Vec::new();
        let mut byte = [0_u8; 1];

        while request.len() < 16384 {
            if socket.read(&mut byte).await.unwrap() == 0 {
                return;
            }

            request.push(byte[0]);

            if request.ends_with(b"\r\n\r\n") {
                break;
            }
        }

        let headers = format!(
            "HTTP/1.1 {status} Test\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n",
            body.len()
        );

        socket.write_all(headers.as_bytes()).await.unwrap();

        socket.write_all(&body).await.unwrap();
    });

    (format!("http://{address}/payload"), task)
}

fn setup(url: String, body: &[u8], wrong_hash: bool) -> (TempDir, Worker, String) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("queue.sqlite3");

    let mut queue = Queue::open(&db).unwrap();

    let sha = if wrong_hash {
        "0".repeat(64)
    } else {
        hex::encode(Sha256::digest(body))
    };

    let id = queue
        .add(&NewJob {
            url,
            destination: dir.path().join("payload").to_string_lossy().into_owned(),
            sha256: Some(sha),
            expected_size: Some(body.len() as i64),
            priority: 0,
            idempotency_key: "worker-test".into(),
        })
        .unwrap();

    let worker = Worker::new(db, 60, Duration::from_secs(10)).unwrap();

    (dir, worker, id)
}

#[tokio::test]
async fn empty_queue() {
    let dir = tempfile::tempdir().unwrap();

    let worker = Worker::new(
        dir.path().join("queue.sqlite3"),
        60,
        Duration::from_secs(10),
    )
    .unwrap();

    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);
}

#[tokio::test]
async fn actual_download() {
    let body = vec![42_u8; 1024 * 1024];

    let (url, task) = server(body.clone(), 200).await;

    let (dir, worker, id) = setup(url, &body, false);

    assert_eq!(
        worker.run_once().await.unwrap(),
        Outcome::Completed(id.clone())
    );

    task.await.unwrap();

    let q = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();

    let job = q.get(&id).unwrap().unwrap();

    assert_eq!(job.state, "COMPLETED");
    assert_eq!(job.downloaded, body.len() as i64);
    assert!(job.worker.is_none());

    assert_eq!(std::fs::read(dir.path().join("payload")).unwrap(), body);
}

#[tokio::test]
async fn checksum_failure() {
    let body = vec![17_u8; 4096];

    let (url, task) = server(body.clone(), 200).await;

    let (dir, worker, id) = setup(url, &body, true);

    assert_eq!(
        worker.run_once().await.unwrap(),
        Outcome::Failed(id.clone())
    );

    task.await.unwrap();

    let q = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();

    assert_eq!(q.get(&id).unwrap().unwrap().state, "FAILED");

    assert!(!dir.path().join("payload").exists());
}

#[tokio::test]
async fn http_failure() {
    let body = Vec::new();

    let (url, task) = server(body.clone(), 404).await;

    let (dir, worker, id) = setup(url, &body, false);

    assert_eq!(
        worker.run_once().await.unwrap(),
        Outcome::Failed(id.clone())
    );

    task.await.unwrap();

    assert!(!dir.path().join("payload").exists());
}

#[tokio::test]
async fn no_duplicate_execution() {
    let body = vec![7_u8; 8192];

    let (url, task) = server(body.clone(), 200).await;

    let (_dir, worker, id) = setup(url, &body, false);

    assert_eq!(worker.run_once().await.unwrap(), Outcome::Completed(id));

    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);

    task.await.unwrap();
}

#[test]
fn invalid_worker_configuration() {
    let path = std::path::PathBuf::from("/tmp/unused-worker.sqlite3");

    assert!(Worker::new(path.clone(), 1, Duration::from_secs(10)).is_err());

    assert!(Worker::new(path, 60, Duration::ZERO).is_err());
}
