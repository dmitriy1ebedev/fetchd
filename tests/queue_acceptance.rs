use fetchd_core::queue::{NewJob, Queue};
use tempfile::TempDir;

fn fixture() -> (TempDir, Queue) {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();
    (dir, queue)
}

fn job(key: &str, priority: i64) -> NewJob {
    NewJob {
        url: "https://example.com/file".into(),
        destination: format!("/tmp/fetch-{key}"),
        sha256: Some("a".repeat(64)),
        expected_size: Some(1000),
        priority,
        idempotency_key: key.into(),
    }
}

#[test]
fn persistent_queue() {
    let (dir, mut q) = fixture();
    let id = q.add(&job("one", 0)).unwrap();
    drop(q);

    let q = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();

    assert_eq!(q.get(&id).unwrap().unwrap().state, "QUEUED");
}

#[test]
fn wal_enabled() {
    let (dir, _q) = fixture();

    let c = rusqlite::Connection::open(dir.path().join("queue.sqlite3")).unwrap();

    let mode: String = c
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();

    assert_eq!(mode, "wal");
}

#[test]
fn idempotent_add() {
    let (_dir, mut q) = fixture();
    let j = job("same", 0);

    assert_eq!(q.add(&j).unwrap(), q.add(&j).unwrap());

    assert_eq!(q.list().unwrap().len(), 1);
}

#[test]
fn idempotency_conflict() {
    let (_dir, mut q) = fixture();
    let mut j = job("same", 0);
    q.add(&j).unwrap();
    j.priority = 5;
    assert!(q.add(&j).is_err());
}

#[test]
fn duplicate_destination() {
    let (_dir, mut q) = fixture();
    let mut j = job("one", 0);
    q.add(&j).unwrap();
    j.idempotency_key = "two".into();
    assert!(q.add(&j).is_err());
}

#[test]
fn priority_order() {
    let (_dir, mut q) = fixture();

    q.add(&job("low", -10)).unwrap();
    let high = q.add(&job("high", 10)).unwrap();

    let claimed = q.claim("worker-a").unwrap().unwrap();

    assert_eq!(claimed.id, high);
    assert_eq!(claimed.state, "RUNNING");
    assert_eq!(claimed.attempts, 1);
}

#[test]
fn concurrent_claim() {
    let (dir, mut q) = fixture();

    q.add(&job("one", 0)).unwrap();

    let path = dir.path().join("queue.sqlite3");
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

    let handles: Vec<_> = (0..2)
        .map(|i| {
            let path = path.clone();
            let barrier = barrier.clone();

            std::thread::spawn(move || {
                let mut q = Queue::open(&path).unwrap();
                barrier.wait();
                q.claim(&format!("worker-{i}")).unwrap().is_some()
            })
        })
        .collect();

    let count = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|claimed| *claimed)
        .count();

    assert_eq!(count, 1);
}

#[test]
fn progress_and_worker_guard() {
    let (_dir, mut q) = fixture();
    let id = q.add(&job("one", 0)).unwrap();

    q.claim("worker-a").unwrap();

    q.progress(&id, "worker-a", 500).unwrap();

    assert!(q.progress(&id, "worker-b", 600).is_err());
    assert!(q.progress(&id, "worker-a", 400).is_err());
    assert!(q.progress(&id, "worker-a", 1001).is_err());

    assert_eq!(q.get(&id).unwrap().unwrap().downloaded, 500);
}

#[test]
fn valid_completion() {
    let (_dir, mut q) = fixture();
    let id = q.add(&job("one", 0)).unwrap();

    q.claim("worker-a").unwrap();
    q.progress(&id, "worker-a", 1000).unwrap();

    q.transition(&id, "worker-a", "RUNNING", "VERIFYING")
        .unwrap();

    q.transition(&id, "worker-a", "VERIFYING", "COMPLETED")
        .unwrap();

    let j = q.get(&id).unwrap().unwrap();

    assert_eq!(j.state, "COMPLETED");
    assert!(j.worker.is_none());
}

#[test]
fn invalid_transition() {
    let (_dir, mut q) = fixture();
    let id = q.add(&job("one", 0)).unwrap();

    q.claim("worker-a").unwrap();

    assert!(
        q.transition(&id, "worker-a", "RUNNING", "COMPLETED")
            .is_err()
    );

    assert!(
        q.transition(&id, "worker-b", "RUNNING", "VERIFYING")
            .is_err()
    );
}

#[test]
fn cancel_queued_job() {
    let (_dir, mut q) = fixture();
    let id = q.add(&job("one", 0)).unwrap();

    q.cancel_queued(&id).unwrap();

    assert_eq!(q.get(&id).unwrap().unwrap().state, "CANCELLED");

    assert!(q.claim("worker-a").unwrap().is_none());
}

#[test]
fn invalid_input() {
    let (_dir, mut q) = fixture();
    let mut j = job("one", 0);

    j.url = "file:///etc/passwd".into();
    assert!(q.add(&j).is_err());

    j.url = "https://example.com/file".into();
    j.destination = "relative/path".into();
    assert!(q.add(&j).is_err());
}

#[test]
fn paginated_history_matches_legacy_order() {
    let (_dir, mut q) = fixture();
    for i in 0..27 {
        q.add(&job(&format!("page-{i}"), i % 4)).unwrap();
    }
    let expected: Vec<_> = q.list().unwrap().into_iter().map(|j| j.id).collect();
    let mut actual = Vec::new();
    for offset in (0..35).step_by(7) {
        actual.extend(q.list_page(7, offset).unwrap().into_iter().map(|j| j.id));
    }
    assert_eq!(actual, expected);
    assert!(q.list_page(0, 0).is_err());
    assert!(q.list_page(1001, 0).is_err());
}
#[test]
fn idle_recovery_does_not_write_wal() {
    let (dir, mut q) = fixture();
    let wal = dir.path().join("queue.sqlite3-wal");
    let before = std::fs::read(&wal).unwrap();
    for _ in 0..100 {
        assert_eq!(q.recover_expired().unwrap(), 0);
    }
    assert_eq!(std::fs::read(wal).unwrap(), before);
}
