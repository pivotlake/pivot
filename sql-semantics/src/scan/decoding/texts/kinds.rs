//! Finds out what the texts of a page are like, as that decides how to read them the fastest.

use crate::pipeline::bytes::read_u32;
use crate::pipeline::views::MOST_BYTES_IN_VIEW;
use crate::scan::decoding::split_bytes::SplitBytes;
use crate::simd::prefetch::prefetch;
use vstd::prelude::*;

verus! {

/// Whether it helps to load the 64 bytes after those that are loaded ahead. A processor that can
/// wait for more places of its memory at the same time gains from this.
pub const PREFETCHES_MORE: bool = cfg!(target_arch = "x86_64");

/// How far ahead of the next text its page is loaded. The place of a text is only known once the
/// one before it was read, so the processor cannot do this itself.
const PREFETCHED_BYTES: usize = if PREFETCHES_MORE {
    8192
} else {
    4096
};

/// The same if the texts are close to each other. The processor then sees that one part of the page
/// is read after the other, and loads the next ones itself. Some take longer if they also have to
/// load parts that are further away than these.
const PREFETCHED_BYTES_IF_CLOSE: usize = if PREFETCHES_MORE {
    PREFETCHED_BYTES
} else {
    2048
};

/// So many texts at the start of a page are looked at.
const TEXTS_LOOKED_AT: usize = 64;

/// Texts are close to each other if this is the most that one has with its length, on average. The
/// processor loads so many bytes of its memory at once.
const MOST_BYTES_IF_CLOSE: usize = 64;

/// What the texts of a page are like. They are read the same if this is wrong, but it takes longer.
#[derive(Clone, Copy)]
pub struct TextKind {
    /// Whether some texts are in their views, and others are not. The processor cannot guess then
    /// how the view of the next one is created.
    pub are_mixed: bool,
    /// Whether the next text is usually in the next few bytes that the processor loads.
    pub are_close: bool,
}

impl TextKind {
    /// Looks at the first texts of a page that has `bytes`, where each text follows its length.
    pub fn find(bytes: &SplitBytes) -> TextKind {
        let Some((buffer, start)) = bytes.find_buffer(0) else {
            return TextKind { are_mixed: false, are_close: true };
        };
        let first_bytes: &[u8] = buffer;
        let mut next = start;
        let mut count = 0;
        let mut longer_count = 0;
        while count < TEXTS_LOOKED_AT && first_bytes.len() - next >= 4
            invariant
                next <= first_bytes.len(),
                longer_count <= count <= TEXTS_LOOKED_AT,
            decreases TEXTS_LOOKED_AT - count,
        {
            let len = read_u32(first_bytes, next);
            if len as usize > first_bytes.len() - next - 4 {
                break ;
            }
            if len > MOST_BYTES_IN_VIEW {
                longer_count += 1;
            }
            next += 4 + len as usize;
            count += 1;
        }
        TextKind {
            are_mixed: 0 < longer_count && longer_count < count,
            are_close: next <= count * MOST_BYTES_IF_CLOSE,
        }
    }

    /// Loads the page ahead of the text that starts at `next`.
    #[inline(always)]
    pub fn load_ahead(self, bytes: &[u8], next: usize)
        requires
            next <= bytes.len(),
    {
        let distance = if self.are_close {
            PREFETCHED_BYTES_IF_CLOSE
        } else {
            PREFETCHED_BYTES
        };
        if bytes.len() - next > distance + 64 {
            prefetch(bytes, next + distance);
            if PREFETCHES_MORE {
                prefetch(bytes, next + distance + 64);
            }
        }
    }
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn find_kind(lengths: impl Iterator<Item = usize>) -> (bool, bool) {
        let page = lengths.flat_map(|len| {
            let text = std::iter::repeat_n(b'a', len);
            (len as u32).to_le_bytes().into_iter().chain(text)
        });
        let kind = TextKind::find(&SplitBytes::in_one_buffer(Bytes::from_iter(page)));
        (kind.are_mixed, kind.are_close)
    }

    #[test]
    fn finds_out_what_texts_are_like() {
        let all_short = find_kind((0..1000).map(|i| i % 13));
        let all_long = find_kind((0..1000).map(|i| 13 + i % 40));
        let far_apart = find_kind((0..1000).map(|i| 100 + i % 40));
        let some_long = find_kind((0..1000).map(|i| if i % 20 == 0 { 30 } else { 3 }));
        let only_a_few = find_kind([5, 200].into_iter());

        assert_eq!(all_short, (false, true));
        assert_eq!(all_long, (false, true));
        assert_eq!(far_apart, (false, false));
        assert_eq!(some_long, (true, true));
        assert_eq!(only_a_few, (true, false));
    }
}
