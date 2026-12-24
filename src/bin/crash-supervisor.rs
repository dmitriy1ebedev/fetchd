use anyhow::{Context, Result, ensure};
use fetchd_core::queue::{NewJob, Queue};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    fs,
    process::{Child, Command},
    time::{sleep, timeout},
};

const TTL: i64 = 30;
const TOTAL: u64 = 16 * 1024 * 1024;

async fn wait_for<T>(seconds: u64, mut check: impl FnMut() -> Result<Option<T>>) -> Result<T> {
    let start = Instant::now();

    loop {
        if let Some(value) = check()? {
            return Ok(value);
        }

        ensure!(
            start.elapsed() < Duration::from_secs(seconds),
            "condition timed out after {seconds}s"
        );

        sleep(Duration::from_millis(250)).await;
    }
}

fn lease_expiry(db: &Path, id: &str) -> Result<i64> {
    let conn = Connection::open(db)?;

    conn.busy_timeout(Duration::from_secs(2))?;

    Ok(conn.query_row(
        "SELECT expires_at FROM worker_leases WHERE job_id=?1",
        [id],
        |row| row.get(0),
    )?)
}

fn spawn_worker(binary: &Path, db: &Path, log: &Path) -> Result<Child> {
    let output = std::fs::File::create(log)?;

    Ok(Command::new(binary)
        .arg("run")
        .arg("--database")
        .arg(db)
        .arg("--lease")
        .arg(TTL.to_string())
        .arg("--timeout")
        .arg("120")
        .stdout(Stdio::from(output.try_clone()?))
        .stderr(Stdio::from(output))
        .kill_on_drop(true)
        .spawn()?)
}

async fn stop(child: &mut Child) -> Result<()> {
    if child.try_wait()?.is_none() {
        child.start_kill()?;
    }

    timeout(Duration::from_secs(5), child.wait()).await??;

    Ok(())
}

fn field(text: &str, name: &str) -> Option<String> {
    text.lines()
        .find_map(|line| line.strip_prefix(name))
        .map(str::to_owned)
}

async fn acceptance(bin: &Path, dir: &Path, server: &mut Child) -> Result<()> {
    let db = dir.join("queue.sqlite3");
    let dst = dir.join("payload");
    let part = dir.join("payload.part");
    let server_log = dir.join("server.log");
    let probe = bin.join("worker-probe");

    let metadata = wait_for(10, || {
        let text = std::fs::read_to_string(&server_log)?;

        match (
            field(&text, "URL="),
            field(&text, "SHA256="),
            field(&text, "SIZE="),
        ) {
            (Some(url), Some(sha), Some(size)) => Ok(Some((url, sha, size))),
            _ => Ok(None),
        }
    })
    .await?;

    let (url, sha, size) = metadata;

    ensure!(
        url.starts_with("http://127.0.0.1:"),
        "unexpected server address"
    );

    ensure!(size.parse::<u64>()? == TOTAL, "unexpected fixture size");

    println!("TEST 1/8: HTTP fixture ready — PASS");

    let mut queue = Queue::open(&db)?;

    let id = queue.add(&NewJob {
        url,
        destination: dst.to_string_lossy().into_owned(),
        sha256: Some(sha.clone()),
        expected_size: Some(TOTAL as i64),
        priority: 0,
        idempotency_key: "real-crash-test".into(),
    })?;

    drop(queue);

    let mut worker = spawn_worker(&probe, &db, &dir.join("worker-first.log"))?;

    let first_expiry = wait_for(10, || {
        let queue = Queue::open(&db)?;

        let job = queue.get(&id)?.context("job missing")?;

        if job.state == "RUNNING" {
            Ok(Some(lease_expiry(&db, &id)?))
        } else {
            Ok(None)
        }
    })
    .await?;

    println!("TEST 2/8: Worker claimed job — PASS");

    let renewed = wait_for(40, || {
        let expiry = lease_expiry(&db, &id)?;

        if expiry >= first_expiry + 20 {
            Ok(Some(expiry))
        } else {
            Ok(None)
        }
    })
    .await?;

    ensure!(
        worker.try_wait()?.is_none(),
        "worker exited before crash injection"
    );

    let queue = Queue::open(&db)?;

    ensure!(
        queue.get(&id)?.context("job missing")?.state == "RUNNING",
        "worker not running"
    );

    drop(queue);

    println!(
        "TEST 3/8: Lease renewed by {}s — PASS",
        renewed - first_expiry
    );

    worker.start_kill()?;

    let status = timeout(Duration::from_secs(5), worker.wait()).await??;

    use std::os::unix::process::ExitStatusExt;

    ensure!(status.signal() == Some(9), "expected SIGKILL");

    let partial_size = fs::metadata(&part).await?.len();

    ensure!(
        partial_size > 0 && partial_size < TOTAL,
        "invalid partial size"
    );

    ensure!(!dst.exists(), "premature publication");

    println!("TEST 4/8: SIGKILL; partial={partial_size} bytes — PASS");

    let mut queue = Queue::open(&db)?;

    ensure!(queue.recover_expired()? == 0, "lease recovered prematurely");

    drop(queue);

    println!("TEST 5/8: Unexpired lease protected — PASS");

    wait_for(45, || {
        let conn = Connection::open(&db)?;

        let expired: bool = conn.query_row(
            "SELECT expires_at <= unixepoch()
             FROM worker_leases WHERE job_id=?1",
            [&id],
            |row| row.get(0),
        )?;

        Ok(expired.then_some(()))
    })
    .await?;

    let report = fetchd_core::recovery::recover(&db, 3)?;

    ensure!(
        report.expired == 1 && report.requeued == 1,
        "unexpected recovery result: {report:?}"
    );

    println!("TEST 6/8: Natural lease expiry and requeue — PASS");

    let mut resumed = spawn_worker(&probe, &db, &dir.join("worker-resumed.log"))?;

    let status = timeout(Duration::from_secs(90), resumed.wait()).await??;

    ensure!(status.success(), "resumed worker failed");

    let http_log = fs::read_to_string(&server_log).await?;

    ensure!(
        http_log
            .lines()
            .any(|line| { line == format!("REQUEST offset={partial_size} ranged=true") }),
        "expected HTTP Range request missing"
    );

    println!("TEST 7/8: HTTP Range resume — PASS");

    let queue = Queue::open(&db)?;

    let job = queue.get(&id)?.context("job missing")?;

    ensure!(job.state == "COMPLETED", "job not completed");
    ensure!(job.attempts == 2, "unexpected attempt count");
    ensure!(job.downloaded == TOTAL as i64, "size mismatch");
    ensure!(job.worker.is_none(), "worker not released");

    let data = fs::read(&dst).await?;

    ensure!(data.len() as u64 == TOTAL, "final size mismatch");

    ensure!(
        hex::encode(Sha256::digest(&data)) == sha,
        "final checksum mismatch"
    );

    ensure!(!part.exists(), "partial file remains");

    let conn = Connection::open(&db)?;

    let leases: i64 = conn.query_row("SELECT COUNT(*) FROM worker_leases", [], |row| row.get(0))?;

    ensure!(leases == 0, "lease remains");

    ensure!(
        server.try_wait()?.is_none(),
        "HTTP fixture exited unexpectedly"
    );

    println!("TEST 8/8: Final SHA256 and queue state — PASS");

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let bin = std::env::current_exe()?
        .parent()
        .context("binary directory missing")?
        .to_path_buf();

    let root = std::env::temp_dir().join("fetchd-acceptance");

    fs::create_dir_all(&root).await?;

    let dir = root.join(format!("crash-test-{}", uuid::Uuid::new_v4()));

    fs::create_dir(&dir).await?;

    println!("TEST DIRECTORY: {}", dir.display());

    let log = std::fs::File::create(dir.join("server.log"))?;

    let mut server = Command::new(bin.join("slow-http"))
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log))
        .kill_on_drop(true)
        .spawn()?;

    let result = timeout(
        Duration::from_secs(210),
        acceptance(&bin, &dir, &mut server),
    )
    .await;

    stop(&mut server).await?;

    match result {
        Ok(inner) => inner?,
        Err(_) => anyhow::bail!("global acceptance timeout"),
    }

    println!("=== PROCESS ACCEPTANCE: 8/8 PASS ===");
    println!("=== END OF SUPERVISOR ===");

    Ok(())
}
