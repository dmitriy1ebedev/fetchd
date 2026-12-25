use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{path::Path, process::Stdio};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
struct ProcessGroup(Option<rustix::process::Pid>);
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
    }
}
struct Stage(std::path::PathBuf);
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn wait_with_gate(
    child: &mut tokio::process::Child,
    gate: &(impl Fn(bool) -> Result<()> + Sync),
    interval: std::time::Duration,
) -> Result<std::process::ExitStatus> {
    gate(false)?;
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = child.wait() => return Ok(result?),
            _ = tick.tick() => gate(false)?,
        }
    }
}

const MAX_DIAGNOSTIC_LINE: usize = 64 * 1024;

struct BoundedLines<R> {
    reader: R,
    pending: Vec<u8>,
}

impl<R: tokio::io::AsyncBufRead + Unpin> BoundedLines<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            pending: Vec::new(),
        }
    }

    async fn next_line(&mut self) -> Result<Option<String>> {
        loop {
            let buf = self.reader.fill_buf().await?;
            if buf.is_empty() {
                if self.pending.is_empty() {
                    return Ok(None);
                }
                return Ok(Some(String::from_utf8(std::mem::take(&mut self.pending))?));
            }
            let newline = buf.iter().position(|&b| b == b'\n');
            let n = newline.map_or(buf.len(), |i| i + 1);
            let payload = if newline.is_some() { n - 1 } else { n };
            ensure!(
                self.pending.len().saturating_add(payload) <= MAX_DIAGNOSTIC_LINE,
                "browser diagnostic line exceeds 64 KiB"
            );
            self.pending.extend_from_slice(&buf[..payload]);
            self.reader.consume(n);
            if newline.is_some() {
                if self.pending.last() == Some(&b'\r') {
                    self.pending.pop();
                }
                return Ok(Some(String::from_utf8(std::mem::take(&mut self.pending))?));
            }
            tokio::task::yield_now().await;
        }
    }
}

async fn write_with_gate<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
    gate: &(impl Fn(bool) -> Result<()> + Sync),
    interval: std::time::Duration,
) -> Result<()> {
    gate(false)?;
    let write = writer.write_all(bytes);
    tokio::pin!(write);
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut write => return Ok(result?),
            _ = tick.tick() => gate(false)?,
        }
    }
}

pub async fn transfer(
    job: &crate::queue::Job,
    database: &Path,
    owner: &str,
    gate: &(impl Fn(bool) -> Result<()> + Sync),
    parallel: usize,
) -> Result<String> {
    let dst = Path::new(&job.destination);
    let _lock = crate::cleanup::lock(dst)?;
    crate::cleanup::browser_partial(dst, &job.id)?;
    let path = crate::cleanup::browser_stage(dst, &job.id)?;
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().mode(0o700).create(&path)?;
    let stage = Stage(path);
    let file = stage.0.join("payload");
    let root = std::env::var_os("FETCHD_ADAPTER_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
                .join("AI-Server/fetchd/adapters")
        });
    let mut cmd = match job.engine.as_str() {
        "webkit" => tokio::process::Command::new(root.join("fetchd-webkit")),
        "chromium" => {
            let mut c = tokio::process::Command::new(
                if cfg!(target_os = "macos") && Path::new("/opt/homebrew/bin/node").is_file() {
                    "/opt/homebrew/bin/node"
                } else {
                    "node"
                },
            );
            c.arg(root.join("browser/cli.mjs"));
            c
        }
        _ => anyhow::bail!("invalid browser engine"),
    };
    let format = if dst
        .extension()
        .is_some_and(|x| x.eq_ignore_ascii_case("zip"))
    {
        "zip"
    } else {
        "binary"
    };
    let hybrid = format != "zip"
        && parallel > 1
        && job.sha256.is_some()
        && job.expected_size.is_some_and(|n| n >= 8388608);
    cmd.env("FETCHD_PARENT_PID", std::process::id().to_string());
    cmd.process_group(0);
    let mut child = cmd
        .arg(&file)
        .arg(format)
        .args(if hybrid { vec!["handoff"] } else { vec![] })
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("browser spawn failed")?;
    let mut group = ProcessGroup(
        child
            .id()
            .and_then(|id| rustix::process::Pid::from_raw(id as i32)),
    );
    let mut input = child.stdin.take().context("missing stdin")?;
    write_with_gate(
        &mut input,
        job.url.as_bytes(),
        gate,
        std::time::Duration::from_secs(1),
    )
    .await?;
    write_with_gate(&mut input, b"\n", gate, std::time::Duration::from_secs(1)).await?;
    let mut input = Some(input);
    if !hybrid {
        input.take();
    }
    let mut accepted = None;
    let mut lines = BoundedLines::new(BufReader::new(
        child.stderr.take().context("missing stderr")?,
    ));
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        tokio::select! {line=lines.next_line()=>{let Some(line)=line? else {break};if let Ok(v)=serde_json::from_str::<serde_json::Value>(&line) { if v["event"]=="diagnostic" { if let Some(code)=v["code"].as_str().filter(|x| matches!(*x,"navigation_finished"|"navigation_failed"|"download_started"|"navigation_timeout"|"popup_requested"|"javascript_error"|"access_denied"|"rate_limited"|"server_error"|"request_failed"|"login_visible"|"expired_visible"|"challenge_visible"|"download_control_visible"|"download_control_clicked")) { eprintln!("browser diagnostic: {} {}",job.engine,code); } } else if v["event"]=="handoff" && hybrid && accepted.is_none() {gate(false)?;let url=v["url"].as_str().unwrap_or_default();let ok=crate::handoff::range_eligible(url,job.expected_size.unwrap() as u64).await.unwrap_or(false);gate(false)?;if let Some(mut pipe)=input.take(){write_with_gate(&mut pipe, if ok { b"accept\n" } else { b"reject\n" }, gate, std::time::Duration::from_secs(1)).await?;}
        if ok{accepted=Some(url.to_owned());}} else if v["event"]=="progress" {gate(false)?;let q=crate::queue::Queue::open_existing(database)?;if let Some(n)=v["bytes"].as_i64(){q.progress_leased(&job.id,owner,n)?;}
                if let Some(n)=v["total"].as_i64().filter(|n|*n>0){q.browser_total(&job.id,owner,n)?;}
                if let Some(r)=v["bytes_per_second"].as_f64(){q.sample_rate(&job.id,owner,r)?;}}}},_=tick.tick()=>{gate(false)?;}}
    }
    let status = wait_with_gate(&mut child, gate, std::time::Duration::from_secs(1)).await?;
    if status.success() {
        group.0 = None;
    }
    ensure!(status.success(), "browser transfer failed");
    gate(false)?;
    if let Some(url) = accepted {
        drop(_lock);
        let sha = job.sha256.as_deref().context("missing handoff digest")?;
        let n = job.expected_size.context("missing handoff size")? as u64;
        let live = std::sync::atomic::AtomicU64::new(0);
        let q = crate::queue::Queue::open_existing(database)?;
        q.progress_leased(&job.id, owner, 0)?;
        let report_gate = |publish| gate(publish);
        let transfer = crate::segments::download_with_progress(
            &url,
            dst,
            sha,
            n,
            parallel,
            &report_gate,
            &live,
        );
        tokio::pin!(transfer);
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        let mut previous = 0u64;
        let mut last = std::time::Instant::now();
        q.sample_rate(&job.id, owner, 0.0)?;
        loop {
            tokio::select! {
                result = &mut transfer => {
                    match result {
                        Ok(()) => return Ok(sha.to_ascii_lowercase()),
                        Err(e) if e.is::<crate::segments::RangeUnsupported>() => break,
                        Err(e) => return Err(e),
                    }
                }
                _ = tick.tick() => {
                    gate(false)?;
                    let bytes = live.load(std::sync::atomic::Ordering::Relaxed);
                    let now = std::time::Instant::now();
                    let rate = bytes.saturating_sub(previous) as f64 / now.duration_since(last).as_secs_f64().max(0.001);
                    q.progress_leased(&job.id, owner, bytes as i64)?;
                    q.sample_rate(&job.id, owner, rate)?;
                    previous = bytes;
                    last = now;
                }
            }
        }
        gate(false)?;
        return Box::pin(crate::browser::transfer(job, database, owner, gate, 1)).await;
    }
    let mut f = tokio::fs::File::open(&file).await?;
    let mut h = Sha256::new();
    let mut b = vec![0; 1024 * 1024];
    let mut size = 0u64;
    loop {
        let n = f.read(&mut b).await?;
        if n == 0 {
            break;
        }
        h.update(&b[..n]);
        size += n as u64;
        gate(false)?;
    }
    ensure!(
        size > 0 && job.expected_size.is_none_or(|n| n as u64 == size),
        "browser size mismatch"
    );
    let digest = hex::encode(h.finalize());
    ensure!(
        job.sha256
            .as_ref()
            .is_none_or(|s| s.eq_ignore_ascii_case(&digest)),
        "browser digest mismatch"
    );
    f.sync_all().await?;
    gate(true)?;
    crate::queue::Queue::open_existing(database)?.record_digest(&job.id, owner, &digest)?;
    std::fs::hard_link(&file, dst)?;
    std::fs::File::open(dst.parent().context("missing parent")?)?.sync_all()?;
    Ok(digest)
}

#[cfg(test)]
mod browser_lifecycle_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn browser_wait_success() -> Result<()> {
        let mut child = tokio::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .kill_on_drop(true)
            .spawn()?;
        let status = wait_with_gate(&mut child, &|_| Ok(()), Duration::from_millis(20)).await?;
        assert!(status.success());
        Ok(())
    }

    #[tokio::test]
    async fn browser_wait_preserves_failure() -> Result<()> {
        let mut child = tokio::process::Command::new("/bin/sh")
            .args(["-c", "exit 7"])
            .kill_on_drop(true)
            .spawn()?;
        let status = wait_with_gate(&mut child, &|_| Ok(()), Duration::from_millis(20)).await?;
        assert_eq!(status.code(), Some(7));
        Ok(())
    }

    #[tokio::test]
    async fn browser_wait_cancellation_after_stderr_close() -> Result<()> {
        let mut child = tokio::process::Command::new("/bin/sh")
            .args(["-c", "exec 2>&-; exec /bin/sleep 30"])
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()?;
        let group = ProcessGroup(
            child
                .id()
                .and_then(|id| rustix::process::Pid::from_raw(id as i32)),
        );
        let mut stderr = child.stderr.take().context("missing stderr")?;
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), stderr.read_to_end(&mut bytes)).await??;
        let calls = AtomicUsize::new(0);
        let gate = |_| {
            if calls.fetch_add(1, Ordering::SeqCst) >= 3 {
                anyhow::bail!("test lease cancelled");
            }
            Ok(())
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            wait_with_gate(&mut child, &gate, Duration::from_millis(20)),
        )
        .await?;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("test lease cancelled")
        );
        drop(group);
        let status = tokio::time::timeout(Duration::from_secs(2), child.wait()).await??;
        assert!(!status.success());
        Ok(())
    }
}

#[cfg(test)]
mod browser_io_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn bounded_lines_preserve_utf8_crlf_and_eof() -> Result<()> {
        let data = "тест\r\n\nlast".as_bytes();
        let mut lines = BoundedLines::new(BufReader::with_capacity(2, data));
        assert_eq!(lines.next_line().await?.as_deref(), Some("тест"));
        assert_eq!(lines.next_line().await?.as_deref(), Some(""));
        assert_eq!(lines.next_line().await?.as_deref(), Some("last"));
        assert!(lines.next_line().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn bounded_lines_enforce_exact_limit() -> Result<()> {
        let mut data = vec![b'x'; MAX_DIAGNOSTIC_LINE];
        data.push(b'\n');
        let mut lines = BoundedLines::new(BufReader::new(data.as_slice()));
        assert_eq!(lines.next_line().await?.unwrap().len(), MAX_DIAGNOSTIC_LINE);
        let oversized = vec![b'x'; MAX_DIAGNOSTIC_LINE + 1];
        let mut lines = BoundedLines::new(BufReader::new(oversized.as_slice()));
        assert!(
            lines
                .next_line()
                .await
                .unwrap_err()
                .to_string()
                .contains("exceeds")
        );
        assert!(lines.pending.len() <= MAX_DIAGNOSTIC_LINE);
        Ok(())
    }

    #[tokio::test]
    async fn bounded_lines_survive_cancelled_read() -> Result<()> {
        let (mut tx, rx) = tokio::io::duplex(64);
        tx.write_all(b"partial").await?;
        let mut lines = BoundedLines::new(BufReader::new(rx));
        assert!(
            tokio::time::timeout(Duration::from_millis(30), lines.next_line())
                .await
                .is_err()
        );
        tx.write_all(b"-line\n").await?;
        assert_eq!(lines.next_line().await?.as_deref(), Some("partial-line"));
        Ok(())
    }

    #[tokio::test]
    async fn gated_write_preserves_payload() -> Result<()> {
        let (mut tx, mut rx) = tokio::io::duplex(64);
        write_with_gate(&mut tx, b"accept\n", &|_| Ok(()), Duration::from_millis(10)).await?;
        let mut data = [0; 7];
        rx.read_exact(&mut data).await?;
        assert_eq!(&data, b"accept\n");
        Ok(())
    }

    #[tokio::test]
    async fn gated_write_cancels_blocked_input() -> Result<()> {
        let (mut tx, _rx) = tokio::io::duplex(1);
        let calls = AtomicUsize::new(0);
        let gate = |_| {
            if calls.fetch_add(1, Ordering::SeqCst) >= 3 {
                anyhow::bail!("test lease cancelled");
            }
            Ok(())
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            write_with_gate(&mut tx, &[1; 4096], &gate, Duration::from_millis(10)),
        )
        .await?;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("test lease cancelled")
        );
        Ok(())
    }
}

#[cfg(test)]
mod browser_deadline_tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn deadline_drops_process_group() -> Result<()> {
        let mut child = tokio::process::Command::new("/bin/sleep")
            .arg("30")
            .process_group(0)
            .kill_on_drop(true)
            .spawn()?;
        let group = ProcessGroup(
            child
                .id()
                .and_then(|id| rustix::process::Pid::from_raw(id as i32)),
        );
        let result = tokio::time::timeout(Duration::from_millis(50), async {
            let _guard = group;
            wait_with_gate(&mut child, &|_| Ok(()), Duration::from_secs(1)).await
        })
        .await;
        assert!(result.is_err(), "expected external deadline");
        let status = tokio::time::timeout(Duration::from_secs(2), child.wait()).await??;
        assert!(!status.success());
        Ok(())
    }

    #[tokio::test]
    async fn deadline_interrupts_blocked_stdin() -> Result<()> {
        let (mut tx, _rx) = tokio::io::duplex(1);
        let result = tokio::time::timeout(
            Duration::from_millis(50),
            write_with_gate(&mut tx, &[1; 4096], &|_| Ok(()), Duration::from_secs(1)),
        )
        .await;
        assert!(result.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn deadline_interrupts_silent_diagnostics() -> Result<()> {
        let (_tx, rx) = tokio::io::duplex(64);
        let mut lines = BoundedLines::new(BufReader::new(rx));
        let result = tokio::time::timeout(Duration::from_millis(50), lines.next_line()).await;
        assert!(result.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn deadline_removes_private_stage() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("stage");
        std::fs::create_dir(&path)?;
        std::fs::write(path.join("payload"), b"partial")?;
        let stage = Stage(path.clone());
        let result = tokio::time::timeout(Duration::from_millis(50), async {
            let _guard = stage;
            std::future::pending::<()>().await;
        })
        .await;
        assert!(result.is_err());
        assert!(!path.exists());
        Ok(())
    }
}
