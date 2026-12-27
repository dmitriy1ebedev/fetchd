use fetchd_core::{
    daemon::{DaemonConfig, DaemonGuard},
    queue::{NewJob, Queue},
    scheduler::run_scheduler,
};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

fn state() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    dir
}
fn config() -> DaemonConfig {
    DaemonConfig {
        concurrency: 2,
        poll_millis: 100,
        shutdown_timeout_seconds: 3,
        transfer_timeout_seconds: 5,
        ..Default::default()
    }
}
#[test]
fn default_config_valid() {
    assert!(DaemonConfig::default().validate().is_ok());
}
#[test]
fn invalid_concurrency() {
    assert!(
        DaemonConfig {
            concurrency: 17,
            ..Default::default()
        }
        .validate()
        .is_err()
    );
}
#[test]
fn invalid_lease() {
    assert!(
        DaemonConfig {
            lease_seconds: 0,
            ..Default::default()
        }
        .validate()
        .is_err()
    );
}
#[test]
fn singleton() {
    let dir = state();
    let first = DaemonGuard::acquire(dir.path()).unwrap();
    assert!(DaemonGuard::acquire(dir.path()).is_err());
    drop(first);
    assert!(DaemonGuard::acquire(dir.path()).is_ok());
}
#[test]
fn public_state_rejected() {
    let dir = state();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(DaemonGuard::acquire(dir.path()).is_err());
}
#[test]
fn lock_symlink_rejected() {
    let dir = state();
    let target = dir.path().join("target");
    fs::write(&target, b"safe").unwrap();
    std::os::unix::fs::symlink(&target, dir.path().join("daemon.lock")).unwrap();
    assert!(DaemonGuard::acquire(dir.path()).is_err());
    assert_eq!(fs::read(target).unwrap(), b"safe");
}
#[test]
fn lock_hardlink_rejected() {
    let dir = state();
    let target = dir.path().join("target");
    fs::write(&target, b"safe").unwrap();
    fs::hard_link(&target, dir.path().join("daemon.lock")).unwrap();
    assert!(DaemonGuard::acquire(dir.path()).is_err());
}
#[test]
fn config_load_and_unknown_field() {
    let dir = state();
    let p = dir.path().join("config.json");
    fs::write(&p, r#"{"concurrency":8}"#).unwrap();
    assert_eq!(DaemonConfig::load(&p).unwrap().concurrency, 8);
    fs::write(&p, r#"{"unknown":8}"#).unwrap();
    assert!(DaemonConfig::load(&p).is_err());
}
#[tokio::test]
async fn idle_shutdown() {
    let dir = state();
    let guard = DaemonGuard::acquire(dir.path()).unwrap();
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(run_scheduler(guard, config(), rx));
    sleep(Duration::from_millis(300)).await;
    tx.send(true).unwrap();
    let report = timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.worker_errors, 0);
    assert_eq!(report.aborted, 0);
    assert!(DaemonGuard::acquire(dir.path()).is_ok());
}
#[tokio::test]
async fn shutdown_before_claim() {
    let dir = state();
    let guard = DaemonGuard::acquire(dir.path()).unwrap();
    let (_tx, rx) = watch::channel(true);
    let report = run_scheduler(guard, config(), rx).await.unwrap();
    assert_eq!(report.idle, 0);
}
#[tokio::test]
async fn scheduler_processes_multiple_jobs() {
    let dir = state();
    let guard = DaemonGuard::acquire(dir.path()).unwrap();
    let db = guard.database();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let body = "native scheduler acceptance";
    let app =
        axum::Router::new().route("/payload", axum::routing::get(move || async move { body }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut queue = Queue::open(&db).unwrap();
    let mut ids = Vec::new();
    for i in 0..6 {
        ids.push(
            queue
                .add(&NewJob {
                    url: format!("http://{address}/payload"),
                    destination: dir
                        .path()
                        .join(format!("payload-{i}"))
                        .to_string_lossy()
                        .into_owned(),
                    sha256: Some(hex::encode(Sha256::digest(body.as_bytes()))),
                    expected_size: Some(body.len() as i64),
                    priority: 0,
                    idempotency_key: format!("job-{i}"),
                })
                .unwrap(),
        );
    }
    drop(queue);
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(run_scheduler(guard, config(), rx));
    timeout(Duration::from_secs(15), async {
        loop {
            let queue = Queue::open(&db).unwrap();
            if ids
                .iter()
                .all(|id| queue.get(id).unwrap().unwrap().state == "COMPLETED")
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    tx.send(true).unwrap();
    let report = timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.completed, 6);
    assert_eq!(report.worker_errors, 0);
    assert_eq!(report.aborted, 0);
    for i in 0..6 {
        assert_eq!(
            fs::read(dir.path().join(format!("payload-{i}"))).unwrap(),
            body.as_bytes()
        );
    }
    server.abort();
}

#[tokio::test]
async fn bounded_shutdown_requeues_without_lease_wait() {
    let dir = state();
    let guard = DaemonGuard::acquire(dir.path()).unwrap();
    let db = guard.database();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (_s, _) = listener.accept().await.unwrap();
        sleep(Duration::from_secs(30)).await;
    });
    let mut q = Queue::open(&db).unwrap();
    let id = q
        .add(&NewJob {
            url: format!("http://{addr}/slow"),
            destination: dir.path().join("slow").to_string_lossy().into(),
            sha256: None,
            expected_size: None,
            priority: 0,
            idempotency_key: "drain".into(),
        })
        .unwrap();
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(run_scheduler(
        guard,
        DaemonConfig {
            concurrency: 1,
            shutdown_timeout_seconds: 1,
            transfer_timeout_seconds: 60,
            ..config()
        },
        rx,
    ));
    timeout(Duration::from_secs(5), async {
        loop {
            if q.get(&id).unwrap().unwrap().state == "RUNNING" {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    tx.send(true).unwrap();
    let report = timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.interrupted, 1);
    assert_eq!(report.aborted, 0);
    let job = q.get(&id).unwrap().unwrap();
    assert_eq!(job.state, "QUEUED");
    assert_eq!(
        job.attempts, 0,
        "shutdown interruption must refund the attempt"
    );
    assert!(DaemonGuard::acquire(dir.path()).is_ok());
    server.abort();
}
