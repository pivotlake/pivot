//! Bytes held in pieces, in order ([`SegmentedBytes`]): what a read through a
//! cache hands back, a piece per extent of the cache the bytes cross, or the
//! slots a cache keeps an entry in. Holding the pieces holds those slots.

use bytes::Bytes;
use std::borrow::Cow;
use std::ops::Range;

/// Bytes held in pieces, in order.
#[derive(Clone, Default)]
pub struct SegmentedBytes {
    segments: Vec<Bytes>,
    /// Where each segment ends among all the bytes.
    ends: Vec<usize>,
}

impl SegmentedBytes {
    pub fn new(segments: Vec<Bytes>) -> Self {
        let mut end = 0;
        let ends = segments
            .iter()
            .map(|segment| {
                end += segment.len();
                end
            })
            .collect();
        Self { segments, ends }
    }

    pub fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The bytes of `range`, which is within the bytes: borrowed where one
    /// segment holds them all, and copied otherwise.
    pub fn slice(&self, range: Range<usize>) -> Cow<'_, [u8]> {
        assert!(
            range.start <= range.end && range.end <= self.len(),
            "bytes {range:?} of {}",
            self.len()
        );
        if range.is_empty() {
            return Cow::Borrowed(&[]);
        }
        let first = self.ends.partition_point(|end| *end <= range.start);
        let segment_start = self.ends[first] - self.segments[first].len();
        if range.end <= self.ends[first] {
            let in_segment = range.start - segment_start..range.end - segment_start;
            return Cow::Borrowed(&self.segments[first][in_segment]);
        }
        let mut copied = Vec::with_capacity(range.len());
        self.visit_slices(range, |slice| copied.extend_from_slice(slice));
        Cow::Owned(copied)
    }

    /// Hand `visit` the bytes of `range`, which is within the bytes, a
    /// segment's share at a time, in order.
    pub fn visit_slices(&self, range: Range<usize>, mut visit: impl FnMut(&[u8])) {
        assert!(
            range.start <= range.end && range.end <= self.len(),
            "bytes {range:?} of {}",
            self.len()
        );
        let first = self.ends.partition_point(|end| *end <= range.start);
        for (segment, end) in self.segments[first..].iter().zip(&self.ends[first..]) {
            let segment_start = end - segment.len();
            if segment_start >= range.end {
                break;
            }
            let from = range.start.max(segment_start) - segment_start;
            let to = range.end.min(*end) - segment_start;
            visit(&segment[from..to]);
        }
    }

    /// Every byte, copied into one piece.
    pub fn to_vec(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.len());
        for segment in &self.segments {
            bytes.extend_from_slice(segment);
        }
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(bytes: &[u8], segment_len: usize) -> SegmentedBytes {
        let segments = bytes.chunks(segment_len).map(Bytes::copy_from_slice);
        SegmentedBytes::new(segments.collect())
    }

    #[test]
    fn a_slice_within_one_segment_is_borrowed_and_one_across_segments_is_copied() {
        let bytes = cut(&[0, 1, 2, 3, 4, 5, 6, 7], 3);

        let within = bytes.slice(3..6);
        let across = bytes.slice(2..7);

        assert!(matches!(within, Cow::Borrowed([3, 4, 5])));
        assert!(matches!(&across, Cow::Owned(copied) if copied == &[2, 3, 4, 5, 6]));
    }

    #[test]
    fn the_slices_of_a_range_are_each_segments_share_in_order() {
        let bytes = cut(&[0, 1, 2, 3, 4, 5, 6, 7], 3);
        let mut visited = Vec::new();

        bytes.visit_slices(1..7, |slice| visited.push(slice.to_vec()));

        assert_eq!(visited, [vec![1, 2], vec![3, 4, 5], vec![6]]);
        assert_eq!(bytes.to_vec(), [0, 1, 2, 3, 4, 5, 6, 7]);
    }

    #[test]
    fn no_segment_holds_no_byte() {
        let bytes = SegmentedBytes::default();

        let nothing = bytes.slice(0..0);

        assert!(bytes.is_empty() && nothing.is_empty());
    }
}
