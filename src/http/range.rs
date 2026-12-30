//! The `Range` header of a request.

use crate::ranges::ByteRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Asked {
    /// From a byte up to and including another, or to the end.
    From(u64, Option<u64>),
    /// This many last bytes.
    Last(u64),
}

/// A range that cannot be met: it starts past the end.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Unsatisfiable;

/// `None` for anything but one well-formed range: such a header is ignored, as the standard says,
/// and the whole file is sent.
pub(super) fn parse(header: &str) -> Option<Asked> {
    let (unit, range) = header.split_once('=')?;
    if !unit.trim().eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (start, end) = range.trim().split_once('-')?;
    let (start, end) = (start.trim(), end.trim());
    if start.is_empty() {
        return number(end).map(Asked::Last);
    }
    let start = number(start)?;
    if end.is_empty() {
        return Some(Asked::From(start, None));
    }
    let end = number(end)?;
    (start <= end).then_some(Asked::From(start, Some(end)))
}

/// `u64::from_str` would also take a sign.
fn number(text: &str) -> Option<u64> {
    let digits = text.bytes().all(|b| b.is_ascii_digit());
    digits.then(|| text.parse().ok())?
}

impl Asked {
    pub fn within(self, size: u64) -> Result<ByteRange, Unsatisfiable> {
        let range = match self {
            Self::From(start, end) => ByteRange::new(
                start,
                end.map_or(size, |end| end.saturating_add(1).min(size)),
            ),
            Self::Last(count) => ByteRange::new(size.saturating_sub(count), size),
        };
        if range.is_empty() {
            return Err(Unsatisfiable);
        }
        Ok(range)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_range_is_understood() {
        for (header, start, end) in [
            ("bytes=0-", 0, 100),
            ("bytes=0-0", 0, 1),
            ("bytes=10-19", 10, 20),
            ("Bytes = 10 - 19", 10, 20),
            ("bytes=90-500", 90, 100),
            ("bytes=5-18446744073709551615", 5, 100),
            ("bytes=-10", 90, 100),
            ("bytes=-500", 0, 100),
        ] {
            let range = parse(header).unwrap().within(100);
            assert_eq!(range, Ok(ByteRange::new(start, end)), "{header}");
        }
        for header in ["bytes=100-", "bytes=100-200", "bytes=-0"] {
            assert_eq!(
                parse(header).unwrap().within(100),
                Err(Unsatisfiable),
                "{header}"
            );
        }
    }

    #[test]
    fn anything_else_is_ignored() {
        for header in [
            "",
            "bytes",
            "bytes=",
            "bytes=-",
            "items=0-1",
            "bytes=5-4",
            "bytes=a-b",
            "bytes=0-1,3-4",
            "bytes=+1-2",
            "bytes=99999999999999999999-",
        ] {
            assert_eq!(parse(header), None, "{header}");
        }
    }
}
