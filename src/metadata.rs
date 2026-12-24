use crate::{
    batch::{Entry, Manifest},
    source::{Source, repo, segment},
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
pub fn parse(provider: &str, r: &str, rev: &str, v: &Value) -> Result<Manifest> {
    repo(r)?;
    segment(rev)?;
    let mut files = Vec::new();
    let hf = provider == "hf";
    ensure!(hf || provider == "github", "unknown provider");
    let pinned = if hf {
        v["sha"].as_str().context("missing commit SHA")?
    } else {
        rev
    };
    if hf {
        ensure!(
            pinned.len() == 40 && pinned.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid commit SHA"
        );
    }
    let entries = v[if hf { "siblings" } else { "assets" }]
        .as_array()
        .context("missing metadata entries")?;
    for e in entries {
        let Some(name) = e[if hf { "rfilename" } else { "name" }].as_str() else {
            continue;
        };
        let digest = if hf {
            e["lfs"]["sha256"].as_str()
        } else {
            e["digest"].as_str().and_then(|d| d.strip_prefix("sha256:"))
        };
        let Some(sha) = digest else { continue };
        let Some(size) = e["size"].as_u64() else {
            continue;
        };
        let destination = name.replace('/', "__");
        let source = if hf {
            Source::HuggingFace {
                repo: r.into(),
                revision: pinned.into(),
                file: name.into(),
            }
        } else {
            Source::GitHub {
                repo: r.into(),
                tag: rev.into(),
                asset: name.into(),
            }
        };
        files.push(Entry {
            source,
            destination,
            sha256: sha.into(),
            size,
        });
    }
    let m = Manifest { files };
    m.validate()?;
    Ok(m)
}
pub async fn discover(provider: &str, r: &str, rev: &str) -> Result<Manifest> {
    let (owner, name) = repo(r)?;
    segment(rev)?;
    let mut url = match provider {
        "hf" => reqwest::Url::parse("https://huggingface.co/")?,
        "github" => reqwest::Url::parse("https://api.github.com/")?,
        _ => anyhow::bail!("unknown provider"),
    };
    if provider == "hf" {
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid URL"))?
            .clear()
            .extend(["api", "models", owner, name, "revision", rev]);
        url.query_pairs_mut().append_pair("blobs", "true");
    } else {
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid URL"))?
            .clear()
            .extend(["repos", owner, name, "releases", "tags", rev]);
    }
    let client = reqwest::Client::builder()
        .user_agent("fetch")
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let mut response = crate::credentials::authorize(client.get(url.clone()), &url)?
        .send()
        .await?
        .error_for_status()?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            body.len() + chunk.len() <= 8 * 1024 * 1024,
            "metadata too large"
        );
        body.extend_from_slice(&chunk);
    }
    parse(provider, r, rev, &serde_json::from_slice(&body)?)
}
