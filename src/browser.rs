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
    input.write_all(job.url.as_bytes()).await?;
    input.write_all(b"\n").await?;
    let mut input = Some(input);
    if !hybrid {
        input.take();
    }
    let mut accepted = None;
    let mut lines = BufReader::new(child.stderr.take().context("missing stderr")?).lines();
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        tokio::select! {line=lines.next_line()=>{let Some(line)=line? else {break};if let Ok(v)=serde_json::from_str::<serde_json::Value>(&line) { if v["event"]=="diagnostic" { if let Some(code)=v["code"].as_str().filter(|x| matches!(*x,"navigation_finished"|"navigation_failed"|"download_started"|"navigation_timeout"|"popup_requested"|"javascript_error"|"access_denied"|"rate_limited"|"server_error"|"request_failed"|"login_visible"|"expired_visible"|"challenge_visible"|"download_control_visible"|"download_control_clicked")) { eprintln!("browser diagnostic: {} {}",job.engine,code); } } else if v["event"]=="handoff" && hybrid && accepted.is_none() {gate(false)?;let url=v["url"].as_str().unwrap_or_default();let ok=crate::handoff::range_eligible(url,job.expected_size.unwrap() as u64).await.unwrap_or(false);gate(false)?;if let Some(mut pipe)=input.take(){pipe.write_all(if ok{b"accept\n"}else{b"reject\n"}).await?;}
        if ok{accepted=Some(url.to_owned());}} else if v["event"]=="progress" {gate(false)?;let q=crate::queue::Queue::open_existing(database)?;if let Some(n)=v["bytes"].as_i64(){q.progress_leased(&job.id,owner,n)?;}
                if let Some(n)=v["total"].as_i64().filter(|n|*n>0){q.browser_total(&job.id,owner,n)?;}
                if let Some(r)=v["bytes_per_second"].as_f64(){q.sample_rate(&job.id,owner,r)?;}}}},_=tick.tick()=>{gate(false)?;}}
    }
    let status = child.wait().await?;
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
