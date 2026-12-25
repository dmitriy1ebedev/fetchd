#[derive(Debug)]
pub enum TransferError {
    Transport,
    Interrupted,
    Incomplete,
    Http(u16),
    HttpRetry(u16, u64),
}
impl TransferError {
    pub fn from_response(status: u16, headers: &reqwest::header::HeaderMap) -> Self {
        let base = Self::Http(status);
        if base.transient()
            && let Some(seconds) = headers
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(Self::parse_retry_after)
        {
            return Self::HttpRetry(status, seconds);
        }
        base
    }
    fn parse_retry_after(value: &str) -> Option<u64> {
        let value = value.trim_ascii();
        if value.is_empty() {
            return None;
        }
        if value.bytes().all(|b| b.is_ascii_digit()) {
            return value.parse::<u64>().ok().map(|n| n.min(3600));
        }
        let deadline = httpdate::parse_http_date(value).ok()?;
        let delay = deadline
            .duration_since(std::time::SystemTime::now())
            .unwrap_or_default();
        Some(
            delay
                .as_secs()
                .saturating_add(u64::from(delay.subsec_nanos() > 0))
                .min(3600),
        )
    }
    pub fn retry_after(&self) -> Option<u64> {
        match self {
            Self::HttpRetry(_, n) if self.transient() => Some((*n).min(3600)),
            _ => None,
        }
    }
    pub fn transient(&self) -> bool {
        match self {
            Self::Http(n) | Self::HttpRetry(n, _) => matches!(n, 408 | 429 | 500 | 502 | 503 | 504),
            _ => true,
        }
    }
}
impl std::fmt::Display for TransferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport => f.write_str("HTTP transport failed"),
            Self::Interrupted => f.write_str("HTTP body interrupted; partial preserved"),
            Self::Incomplete => f.write_str("incomplete response; partial preserved"),
            Self::Http(n) | Self::HttpRetry(n, _) => write!(f, "HTTP {n}"),
        }
    }
}
impl std::error::Error for TransferError {}

#[cfg(test)]
mod retry_tests {
    use super::*;
    #[test]
    fn strict_retry_after() {
        for (s, expected) in [
            ("0", Some(0)),
            (" 42 ", Some(42)),
            ("3601", Some(3600)),
            ("18446744073709551616", None),
            ("+1", None),
            ("-1", None),
            ("", None),
            ("１２", None),
            ("Wed, 21 Oct 2015 07:28:00 GMT", Some(0)),
        ] {
            assert_eq!(TransferError::parse_retry_after(s), expected);
        }
        let future = httpdate::fmt_http_date(
            std::time::SystemTime::now() + std::time::Duration::from_secs(120),
        );
        assert!((118..=120).contains(&TransferError::parse_retry_after(&future).unwrap()));
        let mut h = reqwest::header::HeaderMap::new();
        h.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("120"),
        );
        for n in [408, 429, 500, 502, 503, 504] {
            assert_eq!(TransferError::from_response(n, &h).retry_after(), Some(120));
        }
        assert_eq!(TransferError::from_response(404, &h).retry_after(), None);
    }
}
