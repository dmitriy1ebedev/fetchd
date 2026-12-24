use anyhow::{Result, ensure};
use reqwest::Url;

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Source {
    Http(String),
    HuggingFace {
        repo: String,
        revision: String,
        file: String,
    },
    GitHub {
        repo: String,
        tag: String,
        asset: String,
    },
}
pub(crate) fn segment(s: &str) -> Result<&str> {
    ensure!(
        !s.is_empty()
            && s.len() <= 255
            && s != "."
            && s != ".."
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
        "invalid source segment"
    );
    Ok(s)
}
pub(crate) fn repo(s: &str) -> Result<(&str, &str)> {
    let (a, b) = s
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("expected owner/repository"))?;
    Ok((segment(a)?, segment(b)?))
}
impl Source {
    pub fn resolve(&self) -> Result<Url> {
        match self {
            Self::Http(raw) => {
                let u = Url::parse(raw)?;
                ensure!(
                    matches!(u.scheme(), "http" | "https")
                        && u.host_str().is_some()
                        && u.username().is_empty()
                        && u.password().is_none()
                        && u.fragment().is_none(),
                    "invalid HTTP source"
                );
                Ok(u)
            }
            Self::HuggingFace {
                repo: r,
                revision,
                file,
            } => {
                let (owner, name) = repo(r)?;
                let mut u = Url::parse("https://huggingface.co/")?;
                let mut p = u
                    .path_segments_mut()
                    .map_err(|_| anyhow::anyhow!("invalid base"))?;
                p.clear()
                    .extend([owner, name, "resolve", segment(revision)?]);
                for s in file.split('/') {
                    p.push(segment(s)?);
                }
                drop(p);
                Ok(u)
            }
            Self::GitHub {
                repo: r,
                tag,
                asset,
            } => {
                let (owner, name) = repo(r)?;
                let mut u = Url::parse("https://github.com/")?;
                u.path_segments_mut()
                    .map_err(|_| anyhow::anyhow!("invalid base"))?
                    .clear()
                    .extend([
                        owner,
                        name,
                        "releases",
                        "download",
                        segment(tag)?,
                        segment(asset)?,
                    ]);
                Ok(u)
            }
        }
    }
}
