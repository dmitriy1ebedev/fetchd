use crate::transfer_error::TransferError;
use anyhow::{Context, Result, ensure};
use fs2::FileExt as LockExt;
use futures_util::{StreamExt, stream};
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::Path,
    sync::Arc,
};
#[derive(Debug, thiserror::Error)]
#[error("server ignored Range")]
pub struct RangeUnsupported;

fn segment_digest(file: &std::fs::File, start: u64, end: u64) -> Result<String> {
    let mut hash = Sha256::new();
    let mut pos = start;
    let mut buf = vec![0; 1024 * 1024];
    while pos <= end {
        let n = (end - pos + 1).min(buf.len() as u64) as usize;
        file.read_exact_at(&mut buf[..n], pos)?;
        hash.update(&buf[..n]);
        pos += n as u64;
    }
    Ok(hex::encode(hash.finalize()))
}

pub fn ranges(size: u64, parallel: usize) -> Result<Vec<(u64, u64)>> {
    ensure!(
        size > 0 && (1..=16).contains(&parallel),
        "invalid segment limits"
    );
    let chunk = size.div_ceil(parallel as u64);
    Ok((0..size)
        .step_by(usize::try_from(chunk)?)
        .map(|start| (start, start.saturating_add(chunk - 1).min(size - 1)))
        .collect())
}
pub fn checkpoint_ranges(size: u64, parallel: usize) -> Result<Vec<(u64, u64)>> {
    checkpoint_ranges_sized(size, parallel, 16 * 1024 * 1024)
}
pub fn checkpoint_ranges_sized(size: u64, parallel: usize, block: u64) -> Result<Vec<(u64, u64)>> {
    let old = ranges(size, parallel)?;
    ensure!(
        [16, 32, 64, 128].contains(&(block / (1024 * 1024))) && block.is_multiple_of(1024 * 1024),
        "invalid block size"
    );
    ensure!(size.div_ceil(block) <= 65536, "too many checkpoint blocks");
    Ok(old
        .into_iter()
        .flat_map(|(a, b)| {
            (a..=b)
                .step_by(block as usize)
                .map(move |start| (start, start.saturating_add(block - 1).min(b)))
        })
        .collect())
}
pub async fn download(raw: &str, out: &Path, sha: &str, size: u64, parallel: usize) -> Result<()> {
    download_controlled(raw, out, sha, size, parallel, &|_| Ok(())).await
}
pub async fn download_controlled(
    raw: &str,
    out: &Path,
    sha: &str,
    size: u64,
    parallel: usize,
    gate: &(dyn Fn(bool) -> Result<()> + Sync),
) -> Result<()> {
    download_with_progress(
        raw,
        out,
        sha,
        size,
        parallel,
        gate,
        &std::sync::atomic::AtomicU64::new(0),
    )
    .await
}
pub async fn download_with_progress(
    raw: &str,
    out: &Path,
    sha: &str,
    size: u64,
    parallel: usize,
    gate: &(dyn Fn(bool) -> Result<()> + Sync),
    progress: &std::sync::atomic::AtomicU64,
) -> Result<()> {
    gate(false)?;
    ensure!(
        sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid SHA256"
    );
    let url = crate::source::Source::Http(raw.into()).resolve()?;
    ranges(size, parallel)?;
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = std::fs::canonicalize(parent)?;
    let m = std::fs::metadata(&parent)?;
    ensure!(
        m.uid() == rustix::process::geteuid().as_raw() && m.mode() & 0o077 == 0,
        "private output directory required"
    );
    let name = out.file_name().context("missing output name")?;
    let dst = parent.join(name);
    let mut lockname = dst.as_os_str().to_os_string();
    lockname.push(".lock");
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(lockname)?;
    let lm = lock.metadata()?;
    ensure!(
        lm.is_file() && lm.nlink() == 1 && lm.uid() == m.uid(),
        "unsafe lock"
    );
    LockExt::try_lock_exclusive(&lock)?;
    ensure!(!dst.exists(), "destination exists");
    let mut tempname = dst.as_os_str().to_os_string();
    tempname.push(".segments.part");
    let temp = std::path::PathBuf::from(tempname);
    let mut mapname = dst.as_os_str().to_os_string();
    mapname.push(".segments.json");
    let map_path = std::path::PathBuf::from(mapname);
    let flags = (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32;
    let (file, mut map) = if map_path.symlink_metadata().is_ok() {
        let mf = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(flags)
            .open(&map_path)?;
        let mm = mf.metadata()?;
        ensure!(
            mm.is_file()
                && mm.nlink() == 1
                && mm.uid() == m.uid()
                && mm.mode() & 0o077 == 0
                && mm.len() <= 8388608,
            "unsafe checkpoint"
        );
        let mut bytes = Vec::new();
        mf.take(8388609).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 8388608, "checkpoint too large");
        let map: crate::segment_map::SegmentMap = serde_json::from_slice(&bytes)?;
        map.validate()?;
        ensure!(
            map.matches(raw, sha, size, parallel),
            "checkpoint identity mismatch"
        );
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(flags)
            .open(&temp)?;
        let fm = f.metadata()?;
        ensure!(
            fm.is_file()
                && fm.nlink() == 1
                && fm.uid() == m.uid()
                && fm.mode() & 0o077 == 0
                && fm.len() == size,
            "unsafe segment data"
        );
        (f, map)
    } else {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(flags)
            .open(&temp)?;
        f.set_len(size)?;
        f.sync_all()?;
        let map = crate::segment_map::SegmentMap::new(raw.into(), sha.into(), size, parallel)?;
        save_map(&map_path, &map)?;
        (f, map)
    };
    if map.digests.is_empty() {
        map.digests.resize(map.completed.len(), None);
    }
    for (i, (a, b)) in map.layout()?.into_iter().enumerate() {
        if map.completed[i]
            && map.digests[i]
                .as_ref()
                .is_none_or(|d| segment_digest(&file, a, b).map_or(true, |actual| actual != *d))
        {
            map.completed[i] = false;
            map.digests[i] = None;
        }
    }
    save_map(&map_path, &map)?;
    let file = Arc::new(file);
    if map.version == 1 {
        let old = map.layout()?;
        let mut next =
            crate::segment_map::SegmentMap::new(raw.into(), sha.into(), size, map.parallel)?;
        for (i, (a, b)) in next.layout()?.into_iter().enumerate() {
            if old
                .iter()
                .enumerate()
                .any(|(j, (x, y))| map.completed[j] && a >= *x && b <= *y)
            {
                next.completed[i] = true;
                next.digests[i] = Some(segment_digest(&file, a, b)?);
            }
        }
        map = next;
        save_map(&map_path, &map)?;
    }
    let ranges = map.remaining()?;
    let pending: u64 = ranges.iter().map(|(_, a, b)| b - a + 1).sum();
    ensure!(
        fs2::available_space(&parent)? >= pending.saturating_add(1024 * 1024 * 1024),
        "insufficient disk space"
    );
    progress.store(size - pending, std::sync::atomic::Ordering::Relaxed);
    let client = reqwest::Client::builder()
        .redirect(crate::credentials::redirect_policy())
        .connect_timeout(std::time::Duration::from_secs(30))
        .read_timeout(std::time::Duration::from_secs(60))
        .timeout(std::time::Duration::from_secs(21600))
        .build()?;
    let mut transfers = stream::iter(ranges)
        .map(|(index, start, end)| {
            let client = client.clone();
            let url = url.clone();
            let file = file.clone();
            async move {
                gate(false)?;
                let mut r = guarded(
                    crate::credentials::authorize(client.get(url.clone()), &url)?
                        .header("Range", format!("bytes={start}-{end}"))
                        .header("Accept-Encoding", "identity")
                        .send(),
                    gate,
                )
                .await?
                .map_err(|_| TransferError::Transport)?;
                if r.status() == reqwest::StatusCode::OK {
                    return Err(RangeUnsupported.into());
                }
                if r.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                    anyhow::bail!(TransferError::from_response(
                        r.status().as_u16(),
                        r.headers()
                    ));
                }
                ensure!(
                    r.headers()
                        .get("Content-Range")
                        .and_then(|v| v.to_str().ok())
                        == Some(format!("bytes {start}-{end}/{size}").as_str()),
                    "invalid segment range"
                );
                ensure!(
                    r.headers()
                        .get("Content-Encoding")
                        .is_none_or(|v| v.as_bytes().eq_ignore_ascii_case(b"identity")),
                    "invalid encoding"
                );
                let mut pos = start;
                let mut digest = Sha256::new();
                let mut buffer = Vec::with_capacity(1024 * 1024);
                let mut written = start;
                while let Some(chunk) = guarded(r.chunk(), gate)
                    .await?
                    .map_err(|_| TransferError::Interrupted)?
                {
                    gate(false)?;
                    let next = pos
                        .checked_add(chunk.len() as u64)
                        .context("segment overflow")?;
                    ensure!(next <= end + 1, "segment oversized");
                    digest.update(&chunk);
                    buffer.extend_from_slice(&chunk);
                    if buffer.len() >= 1024 * 1024 {
                        file.write_all_at(&buffer, written)?;
                        written += buffer.len() as u64;
                        buffer.clear();
                    }
                    progress.fetch_add(chunk.len() as u64, std::sync::atomic::Ordering::Relaxed);
                    pos = next;
                }
                if pos != end + 1 {
                    return Err(TransferError::Incomplete.into());
                }
                file.write_all_at(&buffer, written)?;
                Ok::<(usize, String), anyhow::Error>((index, hex::encode(digest.finalize())))
            }
        })
        .buffer_unordered(parallel);
    let mut first_error = None;
    let mut batch = Vec::new();
    while let Some(result) = transfers.next().await {
        match result {
            Ok((index, digest)) => {
                batch.push((index, digest));
                if batch.len() >= parallel.min(4) {
                    commit_batch(&file, &map_path, &mut map, &mut batch).await?;
                }
            }
            Err(e) => {
                if e.is::<RangeUnsupported>() {
                    drop(transfers);
                    gate(false)?;
                    std::fs::remove_file(&map_path)?;
                    std::fs::remove_file(&temp)?;
                    return Err(e);
                }
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }
    }
    commit_batch(&file, &map_path, &mut map, &mut batch).await?;
    if let Some(e) = first_error {
        return Err(e);
    }

    file.sync_all()?;
    let path = temp.clone();
    let expected = sha.to_owned();
    let verified = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut f = std::fs::File::open(path)?;
        let mut h = Sha256::new();
        let mut b = vec![0; 1024 * 1024];
        loop {
            let n = f.read(&mut b)?;
            if n == 0 {
                break;
            }
            h.update(&b[..n]);
        }
        ensure!(
            hex::encode(h.finalize()).eq_ignore_ascii_case(&expected),
            "SHA256 mismatch"
        );
        Ok(())
    })
    .await?;
    if let Err(e) = verified {
        map.completed.fill(false);
        map.digests.fill(None);
        save_map(&map_path, &map)?;
        return Err(e);
    }
    gate(true)?;
    std::fs::hard_link(&temp, &dst)?;
    std::fs::remove_file(&temp)?;
    std::fs::remove_file(&map_path)?;
    std::fs::File::open(&parent)?.sync_all()?;
    Ok(())
}

async fn commit_batch(
    file: &Arc<std::fs::File>,
    path: &Path,
    map: &mut crate::segment_map::SegmentMap,
    batch: &mut Vec<(usize, String)>,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let f = file.clone();
    tokio::task::spawn_blocking(move || f.sync_data()).await??;
    for (i, digest) in batch.drain(..) {
        map.digests[i] = Some(digest);
        map.completed[i] = true;
    }
    save_map(path, map)?;
    Ok(())
}
fn save_map(path: &Path, map: &crate::segment_map::SegmentMap) -> Result<()> {
    use std::io::Write;
    let parent = path.parent().context("missing checkpoint parent")?;
    let tmp = parent.join(format!(".map-{}", uuid::Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(&serde_json::to_vec(map)?)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)?;
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(tmp);
    }
    result
}

async fn guarded<T>(
    future: impl std::future::Future<Output = T>,
    gate: &(dyn Fn(bool) -> Result<()> + Sync),
) -> Result<T> {
    tokio::pin!(future);
    loop {
        tokio::select! {v=&mut future=>return Ok(v),_=tokio::time::sleep(std::time::Duration::from_millis(250))=>gate(false)?,}
    }
}
