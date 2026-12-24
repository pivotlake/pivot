//! [`FileBytes`]: bytes on their way out of the engine, held on the ring.
//!
//! A file the write path produces is megabytes of encoded pages, and the ring
//! hands out memory in [`BUFFER_SIZE`](super::BUFFER_SIZE) slabs, so those bytes
//! cannot be one allocation. They do not need to be: nothing reads a file back,
//! it is only written out in order. So a file is kept as the runs it was
//! produced in, each one a slab, and the writer walks them.
//!
//! That is what lets the assembler stop copying. The encoder writes each page
//! into one or more slabs. Later stages move the slabs without copying bytes.
//!
//! The two questions the I/O layer asks are the reason this is a type rather
//! than a bare `Vec<Slab>`: how many bytes there are in total, and which bytes
//! come next after `n` of them have been written. The second one is subtle,
//! because a write can complete short in the middle of a run, so resuming means
//! finding the run holding that byte and continuing from partway into it.

use crate::memory::slab::{FrozenSlab, Slab, SlabAllocator};
use bytes::Bytes;

/// One run of a file's bytes.
enum Run {
    /// The slab the bytes were produced in.
    Produced(FrozenSlab),
    /// Bytes a direct read brought back from a file they had been written to.
    ReadBack(Bytes),
}

impl Run {
    fn as_slice(&self) -> &[u8] {
        match self {
            Run::Produced(slab) => slab.as_slice(),
            Run::ReadBack(bytes) => bytes,
        }
    }

    /// Keep the first `at` bytes here and return the remaining ones.
    fn split_off(&mut self, at: usize) -> Self {
        match self {
            Run::Produced(slab) => Run::Produced(slab.split_off(at)),
            Run::ReadBack(bytes) => Run::ReadBack(bytes.split_off(at)),
        }
    }
}

/// The bytes of one output file, as the runs they were produced in. The runs
/// are frozen: a file's bytes are never changed once they are in it, only
/// written out, and freezing is what lets the same slab also be held
/// elsewhere, as a spilled buffer's rows are.
///
/// Every run is ring memory, so the last owner has to drop on a dispatch
/// worker: releasing a slab reaches the worker's memory context.
#[derive(Default)]
pub struct FileBytes {
    runs: Vec<Run>,
    len: usize,
}

impl FileBytes {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append `run` to the file, freezing it. Its whole region counts, so a
    /// caller that allocated a slab larger than it filled must not pass it
    /// here.
    pub fn push_slab(&mut self, run: Slab) {
        self.push_frozen_slab(run.freeze());
    }

    /// Append a run that is already frozen, which may also be held elsewhere.
    pub fn push_frozen_slab(&mut self, run: FrozenSlab) {
        self.len += run.size();
        self.runs.push(Run::Produced(run));
    }

    /// Append a run that a direct read brought back into ring memory, as a
    /// [`ReadData`](crate::ReadData) holds it.
    pub fn push_read_back(&mut self, run: Bytes) {
        self.len += run.len();
        self.runs.push(Run::ReadBack(run));
    }

    /// Append every run of `other`, in order.
    pub fn append(&mut self, other: FileBytes) {
        self.len += other.len;
        self.runs.extend(other.runs);
    }

    /// Keep the first `at` bytes and return the rest without copying page data.
    pub fn split_off(&mut self, at: usize) -> Self {
        assert!(at <= self.len);
        let mut remaining = at;
        let mut index = 0;
        while remaining > 0 {
            let run = &mut self.runs[index];
            let run_len = run.as_slice().len();
            if remaining < run_len {
                let suffix = run.split_off(remaining);
                self.runs.insert(index + 1, suffix);
                index += 1;
                break;
            }
            remaining -= run_len;
            index += 1;
        }
        let suffix = Self {
            runs: self.runs.split_off(index),
            len: self.len - at,
        };
        self.len = at;
        suffix
    }

    /// A file of `runs`, `len` bytes in all, copied one right after the other
    /// into slabs of `allocator`, with zeros after them up to a multiple of
    /// `alignment`. Every slab's address and length are multiples of
    /// `alignment`.
    pub fn copy_from_runs<'a>(
        runs: impl IntoIterator<Item = &'a [u8]>,
        len: usize,
        alignment: usize,
        allocator: &mut SlabAllocator,
    ) -> Self {
        let mut slabs = allocator.get_aligned_slabs(len.next_multiple_of(alignment), alignment);
        let mut slab_index = 0;
        let mut filled = 0;
        for mut run in runs {
            while !run.is_empty() {
                let room = &mut slabs[slab_index].as_mut_slice()[filled..];
                let length = run.len().min(room.len());
                room[..length].copy_from_slice(&run[..length]);
                run = &run[length..];
                filled += length;
                if length == room.len() {
                    slab_index += 1;
                    filled = 0;
                }
            }
        }
        if let Some(last_slab) = slabs.get_mut(slab_index) {
            last_slab.as_mut_slice()[filled..].fill(0);
        }
        let mut file = Self::new();
        for slab in slabs {
            file.push_slab(slab);
        }
        file
    }

    /// Total bytes across every run.
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// How many runs the file is held as.
    pub fn count_runs(&self) -> usize {
        self.runs.len()
    }

    /// The runs in order. Concatenated, they are the file.
    pub fn runs(&self) -> impl Iterator<Item = &[u8]> {
        self.runs.iter().map(Run::as_slice)
    }

    /// Everything left to write once `offset` bytes have been written, run by
    /// run: the rest of the run `offset` falls in, then every run after it.
    /// For a writer that can put several runs on the wire as one operation.
    pub fn runs_from(&self, offset: usize) -> impl Iterator<Item = &[u8]> {
        assert!(
            offset <= self.len,
            "offset {offset} past a {} byte file",
            self.len
        );
        let mut run_start = 0;
        self.runs.iter().filter_map(move |run| {
            let bytes = run.as_slice();
            let start = run_start;
            run_start += bytes.len();
            if offset >= start + bytes.len() {
                None
            } else {
                Some(&bytes[offset.saturating_sub(start)..])
            }
        })
    }

    /// The bytes to write next once `offset` of them have been written: the
    /// rest of the run `offset` falls in, or an empty slice once the whole file
    /// has been written.
    ///
    /// A writer advances by what it managed to write and asks again, so this
    /// resumes a short write from exactly where it stopped, whether it stopped
    /// on a run boundary or inside one.
    pub fn run_at(&self, offset: usize) -> &[u8] {
        assert!(
            offset <= self.len,
            "offset {offset} past a {} byte file",
            self.len
        );
        let mut start = 0;
        for run in &self.runs {
            let bytes = run.as_slice();
            if offset < start + bytes.len() {
                return &bytes[offset - start..];
            }
            start += bytes.len();
        }
        &[]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_copied_from_runs_holds_them_and_zeros_up_to_the_alignment() {
        let (_, mut allocator) = file(&[]);

        let copy = FileBytes::copy_from_runs([&b"abc"[..], b"de"], 5, 4, &mut allocator);

        assert_eq!(written(&copy), b"abcde\0\0\0");
    }

    #[test]
    fn runs_from_an_offset_start_inside_its_run_and_go_on_to_the_end() {
        let (file, _allocator) = file(&[b"abc", b"defg", b"hi"]);

        let from_the_start: Vec<&[u8]> = file.runs_from(0).collect();
        let from_inside_the_second: Vec<&[u8]> = file.runs_from(4).collect();
        let from_the_end: Vec<&[u8]> = file.runs_from(9).collect();

        assert_eq!(from_the_start, [&b"abc"[..], b"defg", b"hi"]);
        assert_eq!(from_inside_the_second, [&b"efg"[..], b"hi"]);
        assert!(from_the_end.is_empty());
    }
    use crate::memory::{SlabAllocator, has_memory_context, init_test_free_pool};

    /// Everything a writer would put on the wire for `file`, in order.
    fn written(file: &FileBytes) -> Vec<u8> {
        file.runs().flatten().copied().collect()
    }

    /// A file of one run per slice, with the allocator that owns their memory.
    /// The pool is installed once per test thread, since a test may build more
    /// than one file and a second context is refused.
    fn file(parts: &[&[u8]]) -> (FileBytes, SlabAllocator) {
        if !has_memory_context() {
            init_test_free_pool(8);
        }
        let mut allocator = SlabAllocator::new(false);
        let mut file = FileBytes::new();
        for part in parts {
            let mut run = allocator.get_slab_of_size(part.len(), false);
            run.as_mut_slice().copy_from_slice(part);
            file.push_slab(run);
        }
        (file, allocator)
    }

    #[test]
    fn split_inside_a_run_preserves_both_parts() {
        let (mut first, _allocator) = file(&[b"abc", b"def", b"ghi"]);

        let second = first.split_off(4);

        assert_eq!(written(&first), b"abcd");
        assert_eq!(written(&second), b"efghi");
    }

    #[test]
    fn the_runs_concatenate_to_the_file() {
        let (file, _allocator) = file(&[b"PAR1", b"a page", b"another page"]);

        assert_eq!(file.len(), 22);
        assert_eq!(written(&file), b"PAR1a pageanother page");
    }

    /// Writing resumes from wherever it stopped, including partway into a run,
    /// which is what a short write leaves behind.
    #[test]
    fn a_write_resumes_from_any_offset() {
        let (file, _allocator) = file(&[b"abcd", b"efgh"]);

        assert_eq!(file.run_at(0), b"abcd");
        assert_eq!(file.run_at(2), b"cd");
        assert_eq!(file.run_at(4), b"efgh");
        assert_eq!(file.run_at(7), b"h");
        assert_eq!(file.run_at(8), b"");
    }

    #[test]
    fn a_run_read_back_splits_like_a_produced_one() {
        let (mut file, _allocator) = file(&[b"abc"]);

        file.push_read_back(Bytes::from_static(b"defg"));
        let rest = file.split_off(5);

        assert_eq!(written(&file), b"abcde");
        assert_eq!(written(&rest), b"fg");
    }

    #[test]
    fn appending_a_file_keeps_the_order_of_its_runs() {
        let (mut first, _allocator) = file(&[b"one"]);
        let (second, _second_allocator) = file(&[b"two", b"three"]);

        first.append(second);

        assert_eq!(written(&first), b"onetwothree");
        assert_eq!(first.len(), 11);
    }
}
