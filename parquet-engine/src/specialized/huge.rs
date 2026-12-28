//! Zeroed memory for a table that is probed at random and too large for the
//! processor's own caches, on huge pages: at 4 KiB a page, such a table has
//! more pages than the processor remembers the place of, and every probe
//! would look its page up first.

use std::sync::atomic::{AtomicU8, AtomicU64};

use super::Error;

/// The size the kernel's huge pages have.
const HUGE_PAGE_BYTES: usize = 2 << 20;

/// Zeroed 64-bit words that the workers of one query share.
pub struct HugeWords {
    /// The mapping, which starts on a huge page.
    mapping: *mut libc::c_void,
    mapped_bytes: usize,
    len: usize,
}

// SAFETY: the mapping is owned, and reached only as atomics.
unsafe impl Send for HugeWords {}
// SAFETY: as above.
unsafe impl Sync for HugeWords {}

impl HugeWords {
    pub fn new(len: usize) -> Result<Self, Error> {
        let bytes = (len.max(1) * 8).div_ceil(HUGE_PAGE_BYTES) * HUGE_PAGE_BYTES;
        // A mapping does not start on a huge page by itself: map one huge
        // page more and give back what lies before and after.
        let padded_bytes = bytes + HUGE_PAGE_BYTES;
        // SAFETY: an anonymous private mapping of fresh memory.
        let padded = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                padded_bytes,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if padded == libc::MAP_FAILED {
            return Err(Error::Unsupported(format!(
                "no memory for a table of {bytes} bytes: {}",
                std::io::Error::last_os_error()
            )));
        }
        let before = (HUGE_PAGE_BYTES - padded as usize % HUGE_PAGE_BYTES) % HUGE_PAGE_BYTES;
        let after = padded_bytes - before - bytes;
        // SAFETY: both ranges lie inside the mapping just made and nothing
        // points into them; the advice is for the part that is kept.
        let mapping = unsafe {
            if before > 0 {
                libc::munmap(padded, before);
            }
            let mapping = padded.add(before);
            libc::munmap(mapping.add(bytes), after);
            #[cfg(target_os = "linux")]
            libc::madvise(mapping, bytes, libc::MADV_HUGEPAGE);
            mapping
        };
        Ok(Self {
            mapping,
            mapped_bytes: bytes,
            len,
        })
    }

    pub fn as_slice(&self) -> &[AtomicU64] {
        // SAFETY: the mapping holds `len` zero-initialized words, aligned to
        // a huge page, for as long as `self` lives.
        unsafe { std::slice::from_raw_parts(self.mapping as *const AtomicU64, self.len) }
    }
}

impl HugeWords {
    /// The words' bytes, eight a word.
    pub fn as_bytes(&self) -> &[AtomicU8] {
        // SAFETY: the mapping holds `8 * len` zero-initialized bytes for as
        // long as `self` lives, and an atomic byte needs no alignment.
        unsafe { std::slice::from_raw_parts(self.mapping as *const AtomicU8, self.len * 8) }
    }
}

impl Drop for HugeWords {
    fn drop(&mut self) {
        // SAFETY: the mapping was made by `new` and is not used after this.
        unsafe {
            libc::munmap(self.mapping, self.mapped_bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;

    #[test]
    fn words_start_at_zero_and_keep_what_is_stored() {
        let words = HugeWords::new(300_000).unwrap();

        words.as_slice()[299_999].fetch_or(5, Ordering::Relaxed);

        assert_eq!(words.as_slice().len(), 300_000);
        assert_eq!(words.as_slice()[0].load(Ordering::Relaxed), 0);
        assert_eq!(words.as_slice()[299_999].load(Ordering::Relaxed), 5);
    }
}
