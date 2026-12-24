use anyhow::{Context, Result, ensure};
use fetchd_core::{
    queue::{NewJob, Queue},
    recovery::recover,
    worker::{Outcome, Worker},
};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::{
    os::unix::process::ExitStatusExt,
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    process::{Child, Command},
    time::{sleep, timeout},
};

async fn wait_for<T>(seconds: u64, mut check: impl FnMut() -> Result<Option<T>>) -> Result<T> {
    let start = Instant::now();
    loop {
        if let Some(value) = check()? {
            return Ok(value);
        }
        ensure!(
            start.elapsed() < Duration::from_secs(seconds),
            "condition timeout"
        );
        sleep(Duration::from_millis(250)).await;
    }
}

fn field(text: &str, name: &str) -> Option<String> {
    text.lines()
        .find_map(|line| line.strip_prefix(name))
        .map(str::to_owned)
}

fn spawn_logged(command: &mut Command, log: &Path) -> Result<Child> {
    let output = std::fs::File::create(log)?;
    Ok(command
        .stdout(Stdio::from(output.try_clone()?))
        .stderr(Stdio::from(output))
        .kill_on_drop(true)
        .spawn()?)
}

fn requests(log: &Path) -> Result<usize> {
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|line| line.starts_with("REQUEST "))
        .count())
}

async fn acceptance(bin: &Path, dir: &Path, server: &mut Child) -> Result<()> {
    let db = dir.join("queue.sqlite3");
    let dst = dir.join("payload");
    let part = dir.join("payload.part");
    let server_log = dir.join("server.log");
    let probe_log = dir.join("probe.log");
    let (url, sha, size) = wait_for(10, || {
        let text = std::fs::read_to_string(&server_log)?;
        match (
            field(&text, "URL="),
            field(&text, "SHA256="),
            field(&text, "SIZE="),
        ) {
            (Some(u), Some(h), Some(s)) => Ok(Some((u, h, s))),
            _ => Ok(None),
        }
    })
    .await?;
    let size: i64 = size.parse()?;
    ensure!(
        url.starts_with("http://127.0.0.1:") && size == 16 * 1024 * 1024,
        "invalid fixture"
    );
    println!("TEST 1/8: HTTP fixture ready — PASS");
    let mut queue = Queue::open(&db)?;
    let id = queue.add(&NewJob {
        url,
        destination: dst.to_string_lossy().into_owned(),
        sha256: Some(sha.clone()),
        expected_size: Some(size),
        priority: 0,
        idempotency_key: "commit-boundary-test".into(),
    })?;
    drop(queue);
    let mut command = Command::new(bin.join("commit-probe"));
    command.arg("--database").arg(&db).arg("--lease").arg("30");
    let mut probe = spawn_logged(&mut command, &probe_log)?;
    let marker = format!("PUBLISHED_BEFORE_COMMIT: {id}");
    wait_for(130, || {
        ensure!(probe.try_wait()?.is_none(), "probe exited prematurely");
        Ok(std::fs::read_to_string(&probe_log)?
            .lines()
            .any(|line| line == marker)
            .then_some(()))
    })
    .await?;
    let job = Queue::open(&db)?.get(&id)?.context("job missing")?;
    ensure!(
        job.state == "RUNNING" && job.attempts == 1,
        "unexpected precommit state"
    );
    ensure!(
        std::fs::metadata(&dst)?.len() == size as u64 && !part.exists(),
        "publication incomplete"
    );
    let data = tokio::fs::read(&dst).await?;
    ensure!(
        hex::encode(Sha256::digest(&data)) == sha,
        "published SHA mismatch"
    );
    drop(data);
    println!("TEST 2/8: Verified publication before SQLite commit — PASS");
    let before = requests(&server_log)?;
    ensure!(before == 1, "unexpected HTTP request count");
    probe.start_kill()?;
    let status = timeout(Duration::from_secs(5), probe.wait()).await??;
    ensure!(status.signal() == Some(9), "expected SIGKILL");
    println!("TEST 3/8: Real SIGKILL at commit boundary — PASS");
    let report = recover(&db, 1)?;
    ensure!(
        report.expired == 0 && report.completed == 0,
        "premature recovery"
    );
    ensure!(
        Queue::open(&db)?.get(&id)?.context("job missing")?.state == "RUNNING",
        "live lease changed"
    );
    println!("TEST 4/8: Unexpired lease protected — PASS");
    wait_for(45, || {
        let conn = Connection::open(&db)?;
        let expired: bool = conn.query_row(
            "SELECT expires_at<=unixepoch() FROM worker_leases WHERE job_id=?1",
            [&id],
            |r| r.get(0),
        )?;
        Ok(expired.then_some(()))
    })
    .await?;
    println!("TEST 5/8: Natural lease expiry — PASS");
    let report = recover(&db, 1)?;
    ensure!(
        report.expired == 1 && report.completed == 1 && report.requeued == 0 && report.failed == 0,
        "unexpected reconciliation: {report:?}"
    );
    let job = Queue::open(&db)?.get(&id)?.context("job missing")?;
    ensure!(
        job.state == "COMPLETED"
            && job.attempts == 1
            && job.downloaded == size
            && job.worker.is_none(),
        "invalid final queue state"
    );
    println!("TEST 6/8: Direct COMPLETED at attempt limit — PASS");
    let worker = Worker::new(db.clone(), 30, Duration::from_secs(5))?;
    ensure!(
        worker.run_once().await? == Outcome::Idle,
        "unexpected repeated work"
    );
    ensure!(recover(&db, 1)?.completed == 0, "recovery not idempotent");
    ensure!(
        requests(&server_log)? == before,
        "unexpected repeated HTTP request"
    );
    println!("TEST 7/8: No extra attempt or network request — PASS");
    let data = tokio::fs::read(&dst).await?;
    ensure!(
        data.len() == size as usize && hex::encode(Sha256::digest(&data)) == sha,
        "final integrity failure"
    );
    let leases: i64 =
        Connection::open(&db)?.query_row("SELECT COUNT(*) FROM worker_leases", [], |r| r.get(0))?;
    ensure!(
        leases == 0 && !part.exists() && server.try_wait()?.is_none(),
        "invalid final resources"
    );
    println!("TEST 8/8: Final SHA256 and lease cleanup — PASS");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let bin = std::env::current_exe()?
        .parent()
        .context("missing binary directory")?
        .to_path_buf();
    let root = std::env::temp_dir().join("fetchd-acceptance");
    std::fs::create_dir_all(&root)?;
    let dir = root.join(format!("commit-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir)?;
    println!("TEST DIRECTORY: {}", dir.display());
    let mut server = spawn_logged(
        &mut Command::new(bin.join("slow-http")),
        &dir.join("server.log"),
    )?;
    let result = timeout(
        Duration::from_secs(210),
        acceptance(&bin, &dir, &mut server),
    )
    .await;
    if server.try_wait()?.is_none() {
        server.start_kill()?;
    }
    timeout(Duration::from_secs(5), server.wait()).await??;
    result??;
    println!("=== COMMIT ACCEPTANCE: 8/8 PASS ===");
    println!("=== END OF SUPERVISOR ===");
    Ok(())
}
