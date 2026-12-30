//! Half-open byte ranges and the set of ranges already on disk.

use serde::{Deserialize, Serialize};

/// Half-open range `[start, end)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    pub fn new(start: u64, end: u64) -> Self {
        Self { start, end }
    }

    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.start)
    }

    pub fn is_empty(&self) -> bool {
        self.end <= self.start
    }
}

/// Sorted ranges that neither overlap nor touch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "Vec<ByteRange>", into = "Vec<ByteRange>")]
pub struct RangeSet(Vec<ByteRange>);

impl RangeSet {
    pub fn full(size: u64) -> Self {
        Self::from(vec![ByteRange::new(0, size)])
    }

    pub fn as_slice(&self) -> &[ByteRange] {
        &self.0
    }

    /// Add a range, joining it with those it overlaps or touches.
    pub fn insert(&mut self, range: ByteRange) {
        if range.is_empty() {
            return;
        }
        let from = self.0.partition_point(|r| r.end < range.start);
        let to = self.0.partition_point(|r| r.start <= range.end);
        let mut joined = range;
        if from < to {
            joined.start = joined.start.min(self.0[from].start);
            joined.end = joined.end.max(self.0[to - 1].end);
        }
        self.0.splice(from..to, [joined]);
    }

    /// Number of bytes held.
    pub fn total(&self) -> u64 {
        self.0.iter().map(ByteRange::len).sum()
    }

    /// Bytes held without a break from `offset` on.
    pub fn available_from(&self, offset: u64) -> u64 {
        let next = self.0.partition_point(|r| r.end <= offset);
        match self.0.get(next) {
            Some(r) if r.start <= offset => r.end - offset,
            _ => 0,
        }
    }

    /// First missing range that starts at or after `offset` and before `size`.
    pub fn next_gap(&self, offset: u64, size: u64) -> Option<ByteRange> {
        let start = offset + self.available_from(offset);
        if start >= size {
            return None;
        }
        let next = self.0.partition_point(|r| r.start <= start);
        let end = self.0.get(next).map_or(size, |r| r.start.min(size));
        Some(ByteRange::new(start, end))
    }

    /// All ranges missing from a file of `size` bytes.
    pub fn missing(&self, size: u64) -> Vec<ByteRange> {
        let mut out = Vec::new();
        let mut offset = 0;
        while let Some(gap) = self.next_gap(offset, size) {
            offset = gap.end;
            out.push(gap);
        }
        out
    }

    /// Drop everything at or past `size`.
    pub fn truncate(&mut self, size: u64) {
        self.0.retain(|r| r.start < size);
        if let Some(last) = self.0.last_mut() {
            last.end = last.end.min(size);
        }
    }
}

impl From<Vec<ByteRange>> for RangeSet {
    fn from(ranges: Vec<ByteRange>) -> Self {
        let mut set = Self::default();
        for range in ranges {
            set.insert(range);
        }
        set
    }
}

impl From<RangeSet> for Vec<ByteRange> {
    fn from(set: RangeSet) -> Self {
        set.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(ranges: &[(u64, u64)]) -> RangeSet {
        ranges
            .iter()
            .map(|&(s, e)| ByteRange::new(s, e))
            .collect::<Vec<_>>()
            .into()
    }

    #[test]
    fn insert_joins_overlapping_and_touching_ranges() {
        assert_eq!(set(&[(10, 20), (0, 5), (5, 10)]), set(&[(0, 20)]));
        assert_eq!(set(&[(0, 5), (10, 20), (30, 40), (4, 31)]), set(&[(0, 40)]));
        assert_eq!(set(&[(0, 5), (6, 8)]).as_slice().len(), 2);
        assert_eq!(set(&[(0, 9), (3, 5)]), set(&[(0, 9)]));
        assert_eq!(set(&[(7, 7)]), RangeSet::default());
    }

    #[test]
    fn insert_matches_a_bitmap() {
        let mut seed = 7u64;
        let mut ranges = RangeSet::default();
        let mut bitmap = [false; 200];
        for _ in 0..300 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let start = (seed >> 33) % 190;
            let end = start + (seed >> 50) % 10;
            ranges.insert(ByteRange::new(start, end));
            bitmap[start as usize..end as usize].fill(true);
            for offset in 0..200u64 {
                let run = bitmap[offset as usize..].iter().take_while(|b| **b).count();
                assert_eq!(ranges.available_from(offset), run as u64);
            }
            assert_eq!(ranges.total(), bitmap.iter().filter(|b| **b).count() as u64);
        }
    }

    #[test]
    fn gaps_are_found_from_any_offset() {
        let ranges = set(&[(10, 20), (30, 40)]);
        assert_eq!(ranges.next_gap(0, 50), Some(ByteRange::new(0, 10)));
        assert_eq!(ranges.next_gap(12, 50), Some(ByteRange::new(20, 30)));
        assert_eq!(ranges.next_gap(25, 50), Some(ByteRange::new(25, 30)));
        assert_eq!(ranges.next_gap(35, 50), Some(ByteRange::new(40, 50)));
        assert_eq!(ranges.next_gap(35, 40), None);
        assert_eq!(
            ranges.missing(35),
            vec![ByteRange::new(0, 10), ByteRange::new(20, 30)]
        );
        assert_eq!(RangeSet::full(5).missing(5), vec![]);
    }

    #[test]
    fn truncate_cuts_the_tail() {
        let mut ranges = set(&[(0, 10), (20, 30), (40, 50)]);
        ranges.truncate(25);
        assert_eq!(ranges, set(&[(0, 10), (20, 25)]));
        ranges.truncate(20);
        assert_eq!(ranges, set(&[(0, 10)]));
    }
}
