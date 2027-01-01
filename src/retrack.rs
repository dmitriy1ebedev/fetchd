//! Cross-resource tracker pickup by info-hash (owner request 2027-01-01).
//!
//! Lampa adds a magnet that usually carries trackers of ONE resource (often
//! a private one we cannot announce to). The same movie torrents exist on
//! public mirrors with different announce URLs. We search a public resource
//! by title, keep magnets whose v1 info hash matches, and merge their
//! `tr=` URLs into the magnet BEFORE adding, so the swarm gets more
//! announce sources. Failures are silent: retrackers are a boost, never a
//! requirement for the add.

use std::time::Duration;

/// One search attempt budget: the add response is already instant
/// (pending magnet), so a few seconds here only delay metadata landing.
const SEARCH_TIMEOUT: Duration = Duration::from_secs(5);

fn user_agent() -> String {
    format!("fetchd/{}", env!("CARGO_PKG_VERSION"))
}

/// Percent-encode a UTF-8 title for a URL path segment (rutor-style).
pub fn encode_path(title: &str) -> String {
    let mut out = String::with_capacity(title.len());
    for b in title.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Extract `magnet:?` URIs from an HTML search-results page.
/// Handles `&amp;` entities; stops at quotes, angle brackets, or whitespace.
pub fn extract_magnets(html: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = html;
    while let Some(pos) = rest.find("magnet:?") {
        rest = &rest[pos + "magnet:?".len()..];
        let end = rest
            .find(['"', '\'', '<', '>', ' ', '\n', '\r', '\t'])
            .unwrap_or(rest.len());
        let raw = &rest[..end];
        rest = &rest[end..];
        let link = format!("magnet:?{}", raw.replace("&amp;", "&"));
        if !out.contains(&link) {
            out.push(link);
        }
    }
    out
}

/// Collect `tr=` announce URLs from magnets whose v1 info hash equals `hash`.
/// `hash_of` extracts the lowercase hex info hash from a magnet link.
pub fn trackers_for_hash(
    magnets: &[String],
    hash: &str,
    hash_of: impl Fn(&str) -> Option<String>,
) -> Vec<String> {
    let mut out = Vec::new();
    for m in magnets {
        if hash_of(m).as_deref() != Some(hash) {
            continue;
        }
        for pair in m.split('&') {
            if let Some(tr) = pair.strip_prefix("tr=") {
                let tr = tr.trim();
                if !tr.is_empty() && !out.contains(&tr.to_string()) {
                    out.push(tr.to_string());
                }
            }
        }
    }
    out
}

/// Append missing `tr=` params to a magnet link (dedup by exact substring).
pub fn append_trackers(link: &str, trackers: &[String]) -> String {
    let mut out = link.to_string();
    for tr in trackers {
        let needle = format!("tr={tr}");
        if !out.contains(&needle) {
            out.push('&');
            out.push_str(&needle);
        }
    }
    out
}

/// Search the public resource for `title` and return tracker URLs of magnets
/// with the same info hash. Network failures log and return empty.
pub async fn search_trackers(title: &str, hash: &str) -> Vec<String> {
    if title.trim().is_empty() {
        return Vec::new();
    }
    let url = format!("https://rutor.info/search/{}", encode_path(title.trim()));
    let html = match fetch_page(&url).await {
        Some(h) => h,
        None => return Vec::new(),
    };
    let magnets = extract_magnets(&html);
    let found = trackers_for_hash(
        &magnets,
        hash,
        crate::torrent_http::magnet_info_hash_hex_pub,
    );
    if !found.is_empty() {
        tracing::info!(count = found.len(), "cross-resource trackers found");
    }
    found
}

async fn fetch_page(url: &str) -> Option<String> {
    let client = reqwest::Client::builder()
        .user_agent(user_agent())
        .timeout(SEARCH_TIMEOUT)
        .build()
        .ok()?;
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.text().await.ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = r#"<html><td><a href="/743287/x" onclick="copy(this)">
magnet:?xt=urn:btih:37a2a62a99b7d73e296c253f9c20487a6b2c90e3&amp;dn=Jojo&amp;tr=udp://opentor.net:6969&amp;tr=http://retracker.local/announce</a></td>
<td><a href="/1/x">magnet:?xt=urn:btih:DEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEF&amp;dn=Other&amp;tr=udp://other:1/announce</a></td>
<td>magnet:?xt=urn:btih:AERUKZ4JVPG66AJDIVTYTK6N54ASGRLH&amp;dn=B32&amp;tr=udp://mirror.example:1337/announce"</td></html>"#;

    #[test]
    fn extract_magnets_handles_entities_and_dedups() {
        let html = format!("{FIXTURE}{FIXTURE}");
        let mags = extract_magnets(&html);
        assert_eq!(mags.len(), 3, "dedup across repeated fixture");
        assert!(mags[0].contains('&') && !mags[0].contains("&amp;"));
        assert!(mags[0].ends_with("retracker.local/announce"));
    }

    #[test]
    fn trackers_for_hash_matches_hex_and_base32_variants() {
        let mags = extract_magnets(FIXTURE);
        let hash_of = crate::torrent_http::magnet_info_hash_hex_pub;
        // hex match: only the matching magnet's trackers, no foreign ones
        let t = trackers_for_hash(&mags, "37a2a62a99b7d73e296c253f9c20487a6b2c90e3", hash_of);
        assert_eq!(
            t,
            vec!["udp://opentor.net:6969", "http://retracker.local/announce"]
        );
        // base32 form of the same hash matches the lowercase fixture magnet
        let t = trackers_for_hash(&mags, "0123456789abcdef0123456789abcdef01234567", hash_of);
        assert_eq!(t, vec!["udp://mirror.example:1337/announce"]);
        // unknown hash: nothing
        assert!(
            trackers_for_hash(&mags, "0000000000000000000000000000000000000000", hash_of)
                .is_empty()
        );
    }

    #[test]
    fn append_trackers_dedups_and_preserves_encoding() {
        let link = "magnet:?xt=urn:btih:abc&dn=x&tr=udp://a:1/announce";
        let out = append_trackers(
            link,
            &[
                "udp://a:1/announce".to_string(),
                "udp://b%20c:2/announce".to_string(),
            ],
        );
        assert_eq!(
            out,
            "magnet:?xt=urn:btih:abc&dn=x&tr=udp://a:1/announce&tr=udp://b%20c:2/announce"
        );
    }

    #[test]
    fn encode_path_percent_encodes_unicode() {
        assert_eq!(
            encode_path("Кролик Джоджо"),
            "%D0%9A%D1%80%D0%BE%D0%BB%D0%B8%D0%BA%20%D0%94%D0%B6%D0%BE%D0%B4%D0%B6%D0%BE"
        );
        assert_eq!(encode_path("a-b.c~d_e"), "a-b.c~d_e");
    }
}
