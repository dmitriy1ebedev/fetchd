#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}
impl ByteRange {
    pub fn length(self) -> u64 {
        self.end - self.start + 1
    }
    pub fn content_range(self, total: u64) -> String {
        format!("bytes {}-{}/{}", self.start, self.end, total)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeError {
    Invalid,
    Unsatisfiable,
    Multiple,
}
pub fn parse_range(raw: &str, size: u64) -> Result<ByteRange, RangeError> {
    let raw = raw.strip_prefix("bytes=").ok_or(RangeError::Invalid)?;
    if raw.contains(',') {
        return Err(RangeError::Multiple);
    }
    let (a, b) = raw.split_once('-').ok_or(RangeError::Invalid)?;
    fn number(s: &str) -> Result<u64, RangeError> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(RangeError::Invalid);
        }
        s.parse().map_err(|_| RangeError::Invalid)
    }
    if size == 0 {
        return Err(RangeError::Unsatisfiable);
    }
    if a.is_empty() {
        let n = number(b)?;
        if n == 0 {
            return Err(RangeError::Unsatisfiable);
        }
        return Ok(ByteRange {
            start: size.saturating_sub(n),
            end: size - 1,
        });
    }
    let start = number(a)?;
    let end = if b.is_empty() {
        size - 1
    } else {
        number(b)?.min(size - 1)
    };
    if start >= size || start > end {
        return Err(RangeError::Unsatisfiable);
    }
    Ok(ByteRange { start, end })
}
pub async fn seek_range<R: tokio::io::AsyncRead + tokio::io::AsyncSeek + Unpin>(
    mut reader: R,
    range: ByteRange,
) -> std::io::Result<tokio::io::Take<R>> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    if range.start > range.end || range.end == u64::MAX {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid byte range",
        ));
    }
    reader.seek(std::io::SeekFrom::Start(range.start)).await?;
    Ok(reader.take(range.length()))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_and_open() {
        assert_eq!(
            parse_range("bytes=10-19", 100),
            Ok(ByteRange { start: 10, end: 19 })
        );
        assert_eq!(
            parse_range("bytes=90-", 100),
            Ok(ByteRange { start: 90, end: 99 })
        );
        assert_eq!(
            parse_range("bytes=90-999", 100),
            Ok(ByteRange { start: 90, end: 99 })
        );
    }
    #[test]
    fn suffix_and_empty() {
        assert_eq!(
            parse_range("bytes=-10", 100),
            Ok(ByteRange { start: 90, end: 99 })
        );
        assert_eq!(
            parse_range("bytes=-200", 100),
            Ok(ByteRange { start: 0, end: 99 })
        );
        assert_eq!(parse_range("bytes=-0", 100), Err(RangeError::Unsatisfiable));
        assert_eq!(parse_range("bytes=0-", 0), Err(RangeError::Unsatisfiable));
    }
    #[test]
    fn invalid_and_overflow() {
        for s in ["bytes=100-", "bytes=50-40"] {
            assert_eq!(parse_range(s, 100), Err(RangeError::Unsatisfiable));
        }
        for s in [
            "items=0-1",
            "bytes=+1-2",
            "bytes=18446744073709551616-",
            "bytes=-",
            "bytes=1-2-3",
        ] {
            assert_eq!(parse_range(s, 100), Err(RangeError::Invalid));
        }
        assert_eq!(parse_range("bytes=0-1,4-5", 100), Err(RangeError::Multiple));
    }
    #[tokio::test]
    async fn seek_and_exact_limit() {
        use tokio::io::AsyncReadExt;
        let data: Vec<u8> = (0..1048576u32)
            .map(|i| ((i * 31 + i / 251) % 256) as u8)
            .collect();
        for (start, end) in [
            (0, 0),
            (262140, 262160),
            (524288, 600000),
            (1048500, 1048575),
        ] {
            let range = ByteRange { start, end };
            let mut reader = seek_range(std::io::Cursor::new(data.clone()), range)
                .await
                .unwrap();
            let mut actual = Vec::new();
            reader.read_to_end(&mut actual).await.unwrap();
            assert_eq!(actual, data[start as usize..=end as usize]);
            assert_eq!(actual.len() as u64, range.length());
        }
    }
}
