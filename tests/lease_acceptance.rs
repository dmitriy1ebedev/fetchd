use fetchd_core::queue::{NewJob, Queue};
use rusqlite::{Connection, params};
use tempfile::TempDir;

fn fixture() -> (TempDir, Queue, String) {
    let dir = tempfile::tempdir().unwrap();

    let mut q = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();

    let id = q
        .add(&NewJob {
            url: "https://example.com/test".into(),
            destination: dir.path().join("payload").to_string_lossy().into_owned(),
            sha256: Some("a".repeat(64)),
            expected_size: Some(1000),
            priority: 0,
            idempotency_key: "lease-test".into(),
        })
        .unwrap();

    (dir, q, id)
}

fn expire(dir: &TempDir, id: &str) {
    let c = Connection::open(dir.path().join("queue.sqlite3")).unwrap();

    c.execute(
        "UPDATE worker_leases
         SET expires_at=unixepoch()-1
         WHERE job_id=?1",
        params![id],
    )
    .unwrap();
}

#[test]
fn claim_and_ownership() {
    let (_dir, mut q, id) = fixture();
    let j = q.claim_leased(60).unwrap().unwrap();
    let owner = j.worker.unwrap();

    assert_eq!(j.id, id);
    assert!(q.lease_valid(&id, &owner).unwrap());
    assert!(!q.lease_valid(&id, "wrong").unwrap());
    assert!(q.claim_leased(60).unwrap().is_none());
}

#[test]
fn renew_valid_lease() {
    let (_dir, mut q, id) = fixture();
    let owner = q.claim_leased(60).unwrap().unwrap().worker.unwrap();

    q.renew_lease(&id, &owner, 120).unwrap();

    assert!(q.lease_valid(&id, &owner).unwrap());
}

#[test]
fn reject_wrong_owner() {
    let (_dir, mut q, id) = fixture();
    q.claim_leased(60).unwrap();

    assert!(q.renew_lease(&id, "wrong", 60).is_err());
    assert!(q.finish_leased(&id, "wrong", true).is_err());
}

#[test]
fn reject_expired_owner() {
    let (dir, mut q, id) = fixture();
    let owner = q.claim_leased(60).unwrap().unwrap().worker.unwrap();

    expire(&dir, &id);

    assert!(!q.lease_valid(&id, &owner).unwrap());
    assert!(q.renew_lease(&id, &owner, 60).is_err());
    assert!(q.finish_leased(&id, &owner, true).is_err());
}

#[test]
fn recover_expired_job() {
    let (dir, mut q, id) = fixture();
    q.claim_leased(60).unwrap();

    expire(&dir, &id);

    assert_eq!(q.recover_expired().unwrap(), 1);

    let j = q.get(&id).unwrap().unwrap();

    assert_eq!(j.state, "RECOVERING");
    assert!(j.worker.is_none());

    // Recovery is deliberately not an automatic claim.
    assert!(q.claim_leased(60).unwrap().is_none());
}

#[test]
fn preserve_live_job() {
    let (_dir, mut q, id) = fixture();
    q.claim_leased(60).unwrap();

    assert_eq!(q.recover_expired().unwrap(), 0);
    assert_eq!(q.get(&id).unwrap().unwrap().state, "RUNNING");
}

#[test]
fn recovery_is_idempotent() {
    let (dir, mut q, id) = fixture();
    q.claim_leased(60).unwrap();

    expire(&dir, &id);

    assert_eq!(q.recover_expired().unwrap(), 1);
    assert_eq!(q.recover_expired().unwrap(), 0);
}

#[test]
fn successful_completion() {
    let (_dir, mut q, id) = fixture();
    let owner = q.claim_leased(60).unwrap().unwrap().worker.unwrap();

    q.finish_leased(&id, &owner, true).unwrap();

    let j = q.get(&id).unwrap().unwrap();

    assert_eq!(j.state, "COMPLETED");
    assert!(j.worker.is_none());
    assert!(!q.lease_valid(&id, &owner).unwrap());
    assert!(q.finish_leased(&id, &owner, true).is_err());
}

#[test]
fn failed_completion() {
    let (_dir, mut q, id) = fixture();
    let owner = q.claim_leased(60).unwrap().unwrap().worker.unwrap();

    q.finish_leased(&id, &owner, false).unwrap();

    let j = q.get(&id).unwrap().unwrap();

    assert_eq!(j.state, "FAILED");
    assert!(j.error.is_some());
}

#[test]
fn persistent_lease_after_reopen() {
    let (dir, mut q, id) = fixture();
    let owner = q.claim_leased(60).unwrap().unwrap().worker.unwrap();

    drop(q);

    let q = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();

    assert!(q.lease_valid(&id, &owner).unwrap());
}

#[test]
fn invalid_ttl() {
    let (_dir, mut q, _) = fixture();

    assert!(q.claim_leased(0).is_err());
    assert!(q.claim_leased(3601).is_err());
}

#[test]
fn concurrent_leased_claim() {
    let (dir, q, _) = fixture();
    drop(q);

    let path = dir.path().join("queue.sqlite3");

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

    let handles: Vec<_> = (0..2)
        .map(|_| {
            let path = path.clone();
            let barrier = barrier.clone();

            std::thread::spawn(move || {
                let mut q = Queue::open(&path).unwrap();
                barrier.wait();
                q.claim_leased(60).unwrap().is_some()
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
