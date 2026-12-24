use fetchd_core::queue::{NewJob, Queue};
use rusqlite::{Connection, params};
use tempfile::TempDir;

fn fixture() -> (TempDir, Queue, String, String) {
    let dir = tempfile::tempdir().unwrap();

    let mut q = Queue::open(&dir.path().join("queue.sqlite3")).unwrap();

    let id = q
        .add(&NewJob {
            url: "https://example.com/file".into(),
            destination: dir.path().join("payload").to_string_lossy().into_owned(),
            sha256: Some("a".repeat(64)),
            expected_size: Some(1000),
            priority: 0,
            idempotency_key: "fencing-test".into(),
        })
        .unwrap();

    let owner = q.claim_leased(60).unwrap().unwrap().worker.unwrap();

    (dir, q, id, owner)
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
fn legacy_progress_blocked() {
    let (_dir, q, id, owner) = fixture();

    assert!(q.progress(&id, &owner, 500).is_err());
    assert_eq!(q.get(&id).unwrap().unwrap().downloaded, 0);
}

#[test]
fn legacy_transition_blocked() {
    let (_dir, q, id, owner) = fixture();

    assert!(q.transition(&id, &owner, "RUNNING", "VERIFYING").is_err());

    assert!(q.transition(&id, &owner, "RUNNING", "FAILED").is_err());

    assert_eq!(q.get(&id).unwrap().unwrap().state, "RUNNING");
}

#[test]
fn valid_leased_progress() {
    let (_dir, q, id, owner) = fixture();

    q.progress_leased(&id, &owner, 500).unwrap();

    assert_eq!(q.get(&id).unwrap().unwrap().downloaded, 500);
}

#[test]
fn progress_restart_supported() {
    let (_dir, q, id, owner) = fixture();

    q.progress_leased(&id, &owner, 800).unwrap();
    q.progress_leased(&id, &owner, 0).unwrap();
    q.progress_leased(&id, &owner, 100).unwrap();

    assert_eq!(q.get(&id).unwrap().unwrap().downloaded, 100);
}

#[test]
fn wrong_owner_rejected() {
    let (_dir, q, id, _) = fixture();

    assert!(q.progress_leased(&id, "wrong", 500).is_err());
}

#[test]
fn expired_owner_rejected() {
    let (dir, q, id, owner) = fixture();

    expire(&dir, &id);

    assert!(q.progress_leased(&id, &owner, 500).is_err());

    assert!(q.progress(&id, &owner, 500).is_err());
}

#[test]
fn invalid_progress_rejected() {
    let (_dir, q, id, owner) = fixture();

    assert!(q.progress_leased(&id, &owner, -1).is_err());

    assert!(q.progress_leased(&id, &owner, 1001).is_err());
}

#[test]
fn recovered_owner_rejected() {
    let (dir, mut q, id, owner) = fixture();

    expire(&dir, &id);
    q.recover_expired().unwrap();

    assert!(q.progress_leased(&id, &owner, 500).is_err());

    assert!(q.progress(&id, &owner, 500).is_err());
}

#[test]
fn completed_job_rejects_progress() {
    let (_dir, mut q, id, owner) = fixture();

    q.finish_leased(&id, &owner, true).unwrap();

    assert!(q.progress_leased(&id, &owner, 500).is_err());
}
