//! Conservative session-independent range eligibility probe.
use anyhow::{Result, ensure};
use reqwest::{Client, StatusCode, header};
pub async fn range_eligible(raw: &str, size: u64) -> Result<bool> {
    let u = reqwest::Url::parse(raw)?;
    ensure!(
        matches!(u.scheme(), "http" | "https")
            && u.host_str().is_some()
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none()
            && !raw.chars().any(char::is_control),
        "invalid handoff URL"
    );
    if size < 8 * 1024 * 1024 {
        return Ok(false);
    }
    let c = Client::builder()
        .redirect(crate::credentials::redirect_policy())
        .timeout(std::time::Duration::from_secs(10))
        .build()?;
    let r = c
        .get(u)
        .header(header::RANGE, "bytes=0-0")
        .header(header::ACCEPT_ENCODING, "identity")
        .send()
        .await?;
    if r.status() != StatusCode::PARTIAL_CONTENT {
        return Ok(false);
    }
    let expected = format!("bytes 0-0/{size}");
    if r.headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        != Some(expected.as_str())
        || r.headers()
            .get(header::CONTENT_ENCODING)
            .is_some_and(|v| v != "identity")
    {
        return Ok(false);
    }
    let mut r = r;
    let Some(chunk) = r.chunk().await? else {
        return Ok(false);
    };
    Ok(chunk.len() == 1 && r.chunk().await?.is_none())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn probe_range_contract() {
        for valid in [true, false] {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a = l.local_addr().unwrap();
            let t = tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let (mut s, _) = l.accept().await.unwrap();
                let mut b = [0; 4096];
                let _ = s.read(&mut b).await.unwrap();
                let response = if valid {
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/8388608\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx"
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx"
                };
                s.write_all(response.as_bytes()).await.unwrap();
            });
            assert_eq!(
                range_eligible(&format!("http://{a}/file"), 8388608)
                    .await
                    .unwrap(),
                valid
            );
            t.await.unwrap();
        }
    }
}
