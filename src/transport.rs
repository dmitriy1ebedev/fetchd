use crate::transfer_error::TransferError;
use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt;
use reqwest::{Client, StatusCode, Url, header};
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncWriteExt, BufWriter},
};

const BUFFER: usize = 1024 * 1024;
const VERSION: &str = env!("CARGO_PKG_VERSION");

fn suffix(path: &Path, extension: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(extension);
    PathBuf::from(name)
}

async fn regular_size(path: &Path) -> Result<Option<u64>> {
    match fs::symlink_metadata(path).await {
        Ok(meta) => {
            ensure!(meta.file_type().is_file(), "not a regular file");
            Ok(Some(meta.len()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

async fn hash_prefix(path: &Path) -> Result<Sha256> {
    let mut hash = Sha256::new();
    let mut file = fs::File::open(path).await?;
    let mut buffer = vec![0_u8; BUFFER];

    loop {
        let n = file.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }

    Ok(hash)
}

async fn verify(path: &Path, expected: &str, size: Option<u64>) -> Result<()> {
    let actual_size = regular_size(path).await?.context("file missing")?;

    if let Some(size) = size {
        ensure!(actual_size == size, "size mismatch");
    }

    let actual = hex::encode(hash_prefix(path).await?.finalize());

    ensure!(actual.eq_ignore_ascii_case(expected), "SHA256 mismatch");

    Ok(())
}

fn parse_range(value: &str) -> Result<(u64, u64, u64)> {
    let value = value.strip_prefix("bytes ").context("invalid range unit")?;

    let (range, total) = value.split_once('/').context("invalid range total")?;

    let (start, end) = range.split_once('-').context("invalid range bounds")?;

    let start: u64 = start.parse()?;
    let end: u64 = end.parse()?;
    let total: u64 = total.parse()?;

    ensure!(
        total > 0 && start <= end && end < total,
        "invalid range bounds"
    );

    Ok((start, end, total))
}

fn publish(part: &Path, dst: &Path) -> Result<()> {
    // Atomic no-overwrite publication on the same filesystem.
    std::fs::hard_link(part, dst).context("publication failed; destination may exist")?;

    std::fs::remove_file(part)?;

    Ok(())
}

async fn quarantine(part: &Path) -> Result<()> {
    let bad = suffix(part, &format!(".bad-{}", uuid::Uuid::new_v4()));

    fs::rename(part, bad).await?;
    Ok(())
}

async fn guarded_wait<T>(
    future: impl std::future::Future<Output = T>,
    gate: &(dyn Fn(bool) -> Result<()> + Sync),
) -> Result<T> {
    tokio::pin!(future);
    loop {
        tokio::select! {
            result=&mut future=>return Ok(result),
            _=tokio::time::sleep(Duration::from_millis(250))=>gate(false)?,
        }
    }
}

async fn fetch(
    client: &Client,
    url: &Url,
    dst: &Path,
    sha: Option<&str>,
    size: Option<u64>,
    gate: &(dyn Fn(bool) -> Result<()> + Sync),
    checkpoint: &(dyn Fn(&str) -> Result<()> + Sync),
) -> Result<String> {
    gate(false)?;
    let part = suffix(dst, ".part");

    if regular_size(dst).await?.is_some() {
        let expected = sha.context("destination exists without trusted checksum")?;

        verify(dst, expected, size).await?;

        gate(true)?;
        checkpoint(expected)?;
        println!("ALREADY VERIFIED");
        return Ok(expected.to_ascii_lowercase());
    }

    let mut offset = regular_size(&part).await?.unwrap_or(0);

    if sha.is_none() {
        offset = 0;
    }

    if let Some(total) = size
        && offset >= total
    {
        if offset == total
            && let Some(expected) = sha
            && verify(&part, expected, size).await.is_ok()
        {
            fs::File::open(&part).await?.sync_all().await?;
            gate(true)?;
            checkpoint(expected)?;
            publish(&part, dst)?;
            println!("COMPLETE: verified partial published");
            return Ok(expected.to_ascii_lowercase());
        }
        offset = 0;
    }

    let mut request = client
        .get(url.clone())
        .header(header::ACCEPT_ENCODING, "identity");

    if offset > 0 {
        request = request.header(header::RANGE, format!("bytes={offset}-"));
    }

    let request = crate::credentials::authorize(request, url)?;
    let mut response = guarded_wait(request.send(), gate)
        .await?
        .map_err(|_| TransferError::Transport)?;

    if let Some(encoding) = response.headers().get(header::CONTENT_ENCODING) {
        ensure!(
            encoding.to_str()?.eq_ignore_ascii_case("identity"),
            "unexpected Content-Encoding"
        );
    }

    let length = response.content_length();

    let total = match response.status() {
        StatusCode::OK => {
            offset = 0;

            if let (Some(expected), Some(remote)) = (size, length) {
                ensure!(expected == remote, "unexpected Content-Length");
            }

            size.or(length)
        }

        StatusCode::PARTIAL_CONTENT => {
            ensure!(offset > 0, "unsolicited partial response");

            let value = response
                .headers()
                .get(header::CONTENT_RANGE)
                .context("Content-Range missing")?
                .to_str()?;

            let (start, end, remote_total) = parse_range(value)?;

            ensure!(
                start == offset && end == remote_total - 1,
                "invalid Content-Range"
            );

            if let Some(expected) = size {
                ensure!(expected == remote_total, "remote size changed");
            }

            if let Some(length) = length {
                ensure!(length == end - start + 1, "invalid range length");
            }

            Some(remote_total)
        }

        StatusCode::RANGE_NOT_SATISFIABLE if offset > 0 && sha.is_some() => {
            let remote_total = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("bytes */"))
                .and_then(|v| v.parse::<u64>().ok());
            if remote_total == Some(offset) && size.is_none_or(|expected| expected == offset) {
                let expected = sha.context("trusted checksum required")?;
                guarded_wait(verify(&part, expected, Some(offset)), gate).await??;
                fs::File::open(&part).await?.sync_all().await?;
                gate(true)?;
                checkpoint(expected)?;
                publish(&part, dst)?;
                println!("COMPLETE: verified partial published after HTTP 416");
                return Ok(expected.to_ascii_lowercase());
            }
            bail!(TransferError::from_response(416, response.headers()));
        }

        status => bail!(TransferError::from_response(
            status.as_u16(),
            response.headers()
        )),
    };

    let mut hash = if offset > 0 {
        hash_prefix(&part).await?
    } else {
        Sha256::new()
    };

    let mut options = fs::OpenOptions::new();

    options
        .create(true)
        .write(true)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);

    if offset > 0 {
        options.append(true);
    } else {
        options.truncate(true);
    }

    let file = options.open(&part).await?;
    let mut writer = BufWriter::with_capacity(BUFFER, file);

    let mut current = offset;
    let mut last = Instant::now();

    println!("DOWNLOAD offset={} total={:?}", offset, total);

    loop {
        if let Err(e) = gate(false) {
            writer.flush().await?;
            writer.get_ref().sync_all().await?;
            return Err(e);
        }
        let received = match guarded_wait(response.chunk(), gate).await {
            Ok(r) => r,
            Err(e) => {
                writer.flush().await?;
                writer.get_ref().sync_all().await?;
                return Err(e);
            }
        };
        let chunk = match received {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(_) => {
                writer.flush().await?;
                writer.get_ref().sync_all().await?;
                bail!(TransferError::Interrupted);
            }
        };

        let next = current
            .checked_add(chunk.len() as u64)
            .context("file size overflow")?;

        if total.is_some_and(|total| next > total) {
            writer.flush().await?;
            writer.get_ref().sync_all().await?;
            drop(writer);
            quarantine(&part).await?;
            bail!("response exceeds expected size");
        }

        writer.write_all(&chunk).await?;
        hash.update(&chunk);
        current = next;

        if last.elapsed() >= Duration::from_secs(5) {
            if let Some(total) = total {
                if total > 0 {
                    println!(
                        "PROGRESS {:.2}% ({}/{})",
                        current as f64 * 100.0 / total as f64,
                        current,
                        total
                    );
                }
            } else {
                println!("PROGRESS {} bytes", current);
            }

            last = Instant::now();
        }
    }

    writer.flush().await?;
    writer.get_ref().sync_all().await?;
    drop(writer);

    if total.is_some_and(|total| current != total) {
        bail!(TransferError::Incomplete);
    }

    let actual = hex::encode(hash.finalize());

    if let Some(expected) = sha
        && !actual.eq_ignore_ascii_case(expected)
    {
        quarantine(&part).await?;
        bail!("SHA256 mismatch; file quarantined");
    }

    gate(true)?;
    checkpoint(&actual)?;
    publish(&part, dst)?;

    println!("COMPLETE SHA256={actual}");

    if sha.is_some() {
        println!("INTEGRITY: trusted SHA256 verified");
    } else {
        println!("INTEGRITY: local checksum only");
    }

    Ok(actual)
}

pub async fn download(
    url: String,
    out: PathBuf,
    sha256: Option<String>,
    size: Option<u64>,
    retries: u32,
) -> Result<()> {
    download_controlled(url, out, sha256, size, retries, &|_| Ok(()), &|_| Ok(()))
        .await
        .map(|_| ())
}
pub(crate) async fn download_controlled(
    url: String,
    out: PathBuf,
    sha256: Option<String>,
    size: Option<u64>,
    retries: u32,
    gate: &(dyn Fn(bool) -> Result<()> + Sync),
    checkpoint: &(dyn Fn(&str) -> Result<()> + Sync),
) -> Result<String> {
    ensure!((1..=20).contains(&retries), "invalid retry count");

    let url = Url::parse(&url).map_err(|_| anyhow::anyhow!("invalid URL"))?;

    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none(),
        "invalid HTTP/HTTPS URL"
    );

    if let Some(sha) = &sha256 {
        ensure!(
            sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid SHA256"
        );
    }

    let dst = if out.is_absolute() {
        out
    } else {
        std::env::current_dir()?.join(out)
    };

    let parent = dst.parent().context("invalid destination")?;

    fs::create_dir_all(parent).await?;

    let lock_path = suffix(&dst, ".lock");

    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(lock_path)?;

    FileExt::try_lock_exclusive(&lock)
        .map_err(|_| anyhow::anyhow!("destination already locked"))?;

    let client = crate::credentials::apply_source_policy(
        Client::builder()
            .user_agent(format!("fetch/{VERSION}"))
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(60))
            .timeout(Duration::from_secs(6 * 3600)),
    )
    .build()?;

    for attempt in 1..=retries {
        println!("ATTEMPT {attempt}/{retries}");

        match fetch(
            &client,
            &url,
            &dst,
            sha256.as_deref(),
            size,
            gate,
            checkpoint,
        )
        .await
        {
            Ok(digest) => return Ok(digest),

            Err(e) => {
                eprintln!("ATTEMPT FAILED: {e}");

                if attempt == retries {
                    return Err(e);
                }

                let delay = e
                    .downcast_ref::<TransferError>()
                    .and_then(TransferError::retry_after)
                    .unwrap_or(0)
                    .max(u64::from(attempt * 5));
                tokio::time::sleep(Duration::from_secs(delay)).await;
            }
        }
    }
    anyhow::bail!("retry loop exhausted")
}
