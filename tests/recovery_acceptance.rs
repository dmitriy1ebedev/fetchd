use fetchd_core::{
    queue::{NewJob, Queue},
    recovery::recover,
    worker::{Outcome, Worker},
};
use fs2::FileExt;
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;

const BODY: &[u8] = b"verified recovery payload";

struct Fixture {
    _dir: TempDir,
    db: PathBuf,
    dst: PathBuf,
    id: String,
}

impl Fixture {
    fn new(trusted: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("queue.sqlite3");
        let dst = dir.path().join("payload");

        let mut q = Queue::open(&db).unwrap();

        let id = q
            .add(&NewJob {
                url: "http://127.0.0.1:1/payload".into(),
                destination: dst.to_string_lossy().into_owned(),
                sha256: trusted.then(|| hex::encode(Sha256::digest(BODY))),
                expected_size: Some(BODY.len() as i64),
                priority: 0,
                idempotency_key: "recovery-test".into(),
            })
            .unwrap();

        q.claim_leased(60).unwrap().unwrap();

        Self {
            _dir: dir,
            db,
            dst,
            id,
        }
    }

    fn expire(&self) {
        let conn = Connection::open(&self.db).unwrap();

        conn.execute(
            "UPDATE worker_leases
             SET expires_at=unixepoch()-1
             WHERE job_id=?1",
            [&self.id],
        )
        .unwrap();
    }

    fn state(&self) -> String {
        Queue::open(&self.db)
            .unwrap()
            .get(&self.id)
            .unwrap()
            .unwrap()
            .state
    }

    fn suffix(&self, suffix: &str) -> PathBuf {
        let mut name = self.dst.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    }
}

#[test]
fn expired_job_requeued() {
    let f = Fixture::new(true);
    f.expire();

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.expired, 1);
    assert_eq!(report.requeued, 1);
    assert_eq!(f.state(), "QUEUED");
}

#[test]
fn live_job_preserved() {
    let f = Fixture::new(true);

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.expired, 0);
    assert_eq!(report.requeued, 0);
    assert_eq!(f.state(), "RUNNING");
}

#[test]
fn partial_file_preserved() {
    let f = Fixture::new(true);
    let part = f.suffix(".part");

    fs::write(&part, &BODY[..8]).unwrap();
    f.expire();

    recover(&f.db, 3).unwrap();

    assert_eq!(f.state(), "QUEUED");
    assert_eq!(fs::read(part).unwrap(), &BODY[..8]);
}

#[test]
fn active_file_lock_blocks_requeue() {
    let f = Fixture::new(true);

    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(f.suffix(".lock"))
        .unwrap();

    FileExt::try_lock_exclusive(&lock).unwrap();

    f.expire();

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.locked, 1);
    assert_eq!(report.requeued, 0);
    assert_eq!(f.state(), "RECOVERING");

    drop(lock);

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.requeued, 1);
    assert_eq!(f.state(), "QUEUED");
}

#[test]
fn repeated_recovery_is_idempotent() {
    let f = Fixture::new(true);
    f.expire();

    assert_eq!(recover(&f.db, 3).unwrap().requeued, 1);
    assert_eq!(recover(&f.db, 3).unwrap().requeued, 0);
    assert_eq!(f.state(), "QUEUED");
}

#[test]
fn attempt_limit_enforced() {
    let f = Fixture::new(true);

    let conn = Connection::open(&f.db).unwrap();

    conn.execute("UPDATE jobs SET attempts=3 WHERE id=?1", [&f.id])
        .unwrap();

    f.expire();

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.failed, 1);
    assert_eq!(f.state(), "FAILED");
}

#[test]
fn untrusted_final_file_failed_preserved() {
    let f = Fixture::new(false);

    fs::write(&f.dst, BODY).unwrap();
    f.expire();

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.failed, 1);
    assert_eq!(f.state(), "FAILED");
    assert_eq!(fs::read(&f.dst).unwrap(), BODY);
    let again = recover(&f.db, 3).unwrap();
    assert_eq!(again.failed, 0);
    assert_eq!(again.deferred, 0);
    assert_eq!(f.state(), "FAILED");
}

#[test]
fn destination_symlink_deferred() {
    let f = Fixture::new(true);

    std::os::unix::fs::symlink(Path::new("/dev/null"), &f.dst).unwrap();

    f.expire();

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.deferred, 1);
    assert_eq!(f.state(), "RECOVERING");
}

#[test]
fn lock_symlink_deferred() {
    let f = Fixture::new(true);

    std::os::unix::fs::symlink(Path::new("/dev/null"), f.suffix(".lock")).unwrap();

    f.expire();

    let report = recover(&f.db, 3).unwrap();

    assert_eq!(report.deferred, 1);
    assert_eq!(f.state(), "RECOVERING");
}

#[tokio::test]
async fn verified_final_reused_without_network() {
    let f = Fixture::new(true);
    fs::write(&f.dst, BODY).unwrap();
    f.expire();
    let report = recover(&f.db, 3).unwrap();
    assert_eq!(report.completed, 1);
    assert_eq!(report.requeued, 0);
    let worker = Worker::new(f.db.clone(), 60, Duration::from_secs(5)).unwrap();
    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);
    let job = Queue::open(&f.db).unwrap().get(&f.id).unwrap().unwrap();
    assert_eq!(job.state, "COMPLETED");
    assert_eq!(job.attempts, 1);
    assert_eq!(job.downloaded, BODY.len() as i64);
    assert_eq!(fs::read(&f.dst).unwrap(), BODY);
}

#[tokio::test]
async fn corrupt_final_never_overwritten() {
    let f = Fixture::new(true);
    let corrupt = vec![0_u8; BODY.len()];
    fs::write(&f.dst, &corrupt).unwrap();
    f.expire();
    let report = recover(&f.db, 3).unwrap();
    assert_eq!(report.failed, 1);
    assert_eq!(report.completed, 0);
    let worker = Worker::new(f.db.clone(), 60, Duration::from_secs(5)).unwrap();
    assert_eq!(worker.run_once().await.unwrap(), Outcome::Idle);
    assert_eq!(f.state(), "FAILED");
    assert_eq!(fs::read(&f.dst).unwrap(), corrupt);
    let again = recover(&f.db, 3).unwrap();
    assert_eq!(again.failed, 0);
    assert_eq!(again.deferred, 0);
    assert_eq!(f.state(), "FAILED");
}

#[test]
fn verified_final_at_attempt_limit() {
    let f = Fixture::new(true);
    fs::write(&f.dst, BODY).unwrap();
    Connection::open(&f.db)
        .unwrap()
        .execute("UPDATE jobs SET attempts=3 WHERE id=?1", [&f.id])
        .unwrap();
    f.expire();
    let report = recover(&f.db, 3).unwrap();
    assert_eq!(report.completed, 1);
    assert_eq!(report.failed, 0);
    let job = Queue::open(&f.db).unwrap().get(&f.id).unwrap().unwrap();
    assert_eq!(job.state, "COMPLETED");
    assert_eq!(job.attempts, 3);
    assert!(job.worker.is_none());
}

#[test]
fn direct_completion_is_idempotent() {
    let f = Fixture::new(true);
    fs::write(&f.dst, BODY).unwrap();
    f.expire();
    assert_eq!(recover(&f.db, 3).unwrap().completed, 1);
    assert_eq!(recover(&f.db, 3).unwrap().completed, 0);
    assert_eq!(f.state(), "COMPLETED");
    let leases: i64 = Connection::open(&f.db)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM worker_leases", [], |row| row.get(0))
        .unwrap();
    assert_eq!(leases, 0);
}

#[test]
fn wrong_final_size_failed_preserved() {
    let f = Fixture::new(true);
    fs::write(&f.dst, &BODY[..8]).unwrap();
    f.expire();
    let report = recover(&f.db, 3).unwrap();
    assert_eq!(report.failed, 1);
    assert_eq!(report.completed, 0);
    assert_eq!(f.state(), "FAILED");
    assert_eq!(fs::read(&f.dst).unwrap(), &BODY[..8]);
    let again = recover(&f.db, 3).unwrap();
    assert_eq!(again.failed, 0);
    assert_eq!(again.deferred, 0);
    assert_eq!(f.state(), "FAILED");
}

#[test]
fn published_file_lock_blocks_completion() {
    let f = Fixture::new(true);
    fs::write(&f.dst, BODY).unwrap();
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(f.suffix(".lock"))
        .unwrap();
    FileExt::try_lock_exclusive(&lock).unwrap();
    f.expire();
    let report = recover(&f.db, 3).unwrap();
    assert_eq!(report.locked, 1);
    assert_eq!(report.completed, 0);
    assert_eq!(f.state(), "RECOVERING");
    drop(lock);
    assert_eq!(recover(&f.db, 3).unwrap().completed, 1);
}

#[test]
fn published_hardlink_partial_preserved() {
    let f = Fixture::new(true);
    let part = f.suffix(".part");
    fs::write(&part, BODY).unwrap();
    fs::hard_link(&part, &f.dst).unwrap();
    f.expire();
    assert_eq!(recover(&f.db, 3).unwrap().completed, 1);
    assert_eq!(f.state(), "COMPLETED");
    assert_eq!(fs::read(&f.dst).unwrap(), BODY);
    assert_eq!(fs::read(&part).unwrap(), BODY);
}

#[test]
fn browser_recovery_removes_only_owned_stage() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new(true);
    let parent = f.dst.parent().unwrap();
    fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).unwrap();
    let conn = Connection::open(&f.db).unwrap();
    conn.execute(
        "INSERT INTO job_browser(job_id,engine) VALUES(?1,'chromium')",
        [&f.id],
    )
    .unwrap();
    let owned = parent.join(format!(".browser-{}", f.id));
    let other = parent.join(format!(".browser-{}", uuid::Uuid::new_v4()));
    for p in [&owned, &other] {
        fs::create_dir(p).unwrap();
        fs::set_permissions(p, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(p.join("payload"), BODY).unwrap();
    }
    f.expire();
    assert_eq!(recover(&f.db, 3).unwrap().requeued, 1);
    assert!(!owned.exists());
    assert_eq!(fs::read(other.join("payload")).unwrap(), BODY);
}

#[test]
fn cancel_recovering_preserves_final_and_respects_lock() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new(true);
    fs::set_permissions(f.dst.parent().unwrap(), fs::Permissions::from_mode(0o700)).unwrap();
    let corrupt = vec![0_u8; BODY.len()];
    fs::write(&f.dst, &corrupt).unwrap();
    let part = f.suffix(".part");
    fs::write(&part, &BODY[..8]).unwrap();
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(f.suffix(".lock"))
        .unwrap();
    FileExt::try_lock_exclusive(&lock).unwrap();
    f.expire();
    assert_eq!(recover(&f.db, 3).unwrap().locked, 1);
    let q = Queue::open(&f.db).unwrap();
    assert!(q.control(&f.id, "cancel", None).unwrap());
    assert_eq!(recover(&f.db, 3).unwrap().locked, 1);
    assert_eq!(f.state(), "RECOVERING");
    assert!(part.exists());
    drop(lock);
    recover(&f.db, 3).unwrap();
    assert_eq!(f.state(), "CANCELLED");
    assert_eq!(fs::read(&f.dst).unwrap(), corrupt);
    assert!(!part.exists());
    recover(&f.db, 3).unwrap();
    assert_eq!(f.state(), "CANCELLED");
}
