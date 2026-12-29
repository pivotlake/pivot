//! Marks the rows of a new column that have a value.

use super::open_page::OpenPage;
#[cfg(verus_only)]
use super::picked_rows::BLOCK_LEN;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
#[cfg(verus_only)]
use crate::pipeline::new_column::{MAX_NEW_ROWS, has_mark};
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
use dispatch::arrays::BitmapBuilder;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

/// Which rows have a value. Nothing is written as long as all of them have one, which is often so
/// for the whole column.
pub struct RowMarks {
    /// Has a bit for each row, or none at all if all rows have a value.
    marks: BitmapBuilder,
    row_count: usize,
    capacity: Ghost<nat>,
    max_level: Ghost<u16>,
}

impl RowMarks {
    pub closed spec fn is_valid(&self) -> bool {
        &&& self.marks.values().len() == 0 || self.marks.values().len() == self.row_count
        &&& self.row_count <= self.capacity@ <= MAX_NEW_ROWS
        &&& if self.max_level@ == 0 {
            self.marks.values().len() == 0
        } else {
            self.marks.capacity() == self.capacity@
        }
    }

    pub closed spec fn row_count(&self) -> nat {
        self.row_count as nat
    }

    pub closed spec fn capacity(&self) -> nat {
        self.capacity@
    }

    /// The level that a row with a value has.
    pub closed spec fn max_level(&self) -> u16 {
        self.max_level@
    }

    pub closed spec fn has_value(&self, row: int) -> bool {
        self.marks.values().len() > 0 ==> self.marks.values()[row]
    }

    pub fn new(allocator: &mut SlabAllocator, capacity: usize, max_level: u16) -> (marks: Self)
        requires
            capacity <= MAX_NEW_ROWS,
        ensures
            marks.is_valid(),
            marks.row_count() == 0,
            marks.capacity() == capacity,
            marks.max_level() == max_level,
    {
        let room = if max_level == 0 {
            0
        } else {
            capacity
        };
        RowMarks {
            marks: BitmapBuilder::with_capacity(allocator, room),
            row_count: 0,
            capacity: Ghost(capacity as nat),
            max_level: Ghost(max_level),
        }
    }

    /// Adds `count` rows of `page`, from the one at `first` on.
    pub fn append(&mut self, page: &OpenPage, first: usize, count: usize)
        requires
            old(self).is_valid(),
            old(self).row_count() + count <= old(self).capacity(),
            page.is_valid(),
            page.max_level() == old(self).max_level(),
            first + count <= page.page().row_count(),
        ensures
            final(self).is_valid(),
            final(self).capacity() == old(self).capacity(),
            final(self).max_level() == old(self).max_level(),
            final(self).row_count() == old(self).row_count() + count,
            forall|row: int|
                0 <= row < old(self).row_count() ==> #[trigger] final(self).has_value(row) == old(
                    self,
                ).has_value(row),
            forall|i: int|
                0 <= i < count ==> #[trigger] final(self).has_value(old(self).row_count() + i)
                    == page.has_value(first + i),
    {
        let is_empty = self.marks.is_empty();
        if is_empty && page.have_all_values() {
            self.row_count += count;
            return ;
        }
        proof {
            page.all_have_values_without_levels();
        }
        if is_empty {
            self.marks.append_run(true, self.row_count);
        }
        page.append_marks(first, count, &mut self.marks);
        self.row_count += count;
    }

    /// Adds `count` rows that have a value.
    pub fn append_with_values(&mut self, count: usize)
        requires
            old(self).is_valid(),
            old(self).row_count() + count <= old(self).capacity(),
        ensures
            final(self).is_valid(),
            final(self).capacity() == old(self).capacity(),
            final(self).max_level() == old(self).max_level(),
            final(self).row_count() == old(self).row_count() + count,
            forall|row: int|
                0 <= row < old(self).row_count() ==> #[trigger] final(self).has_value(row) == old(
                    self,
                ).has_value(row),
            forall|i: int|
                0 <= i < count ==> #[trigger] final(self).has_value(old(self).row_count() + i),
    {
        if !self.marks.is_empty() {
            self.marks.append_run(true, count);
        }
        self.row_count += count;
    }

    /// Adds the rows of `page` at `picked`, where the first of them is at `first`.
    pub fn append_picked(&mut self, page: &OpenPage, first: usize, picked: &[u32])
        requires
            old(self).is_valid(),
            old(self).row_count() + picked.len() <= old(self).capacity(),
            page.is_valid(),
            page.max_level() == old(self).max_level(),
            0 < picked.len() <= BLOCK_LEN,
            is_ascending(picked@),
            picked[picked.len() - 1] - picked[0] < BLOCK_LEN,
            first + (picked[picked.len() - 1] - picked[0]) < page.page().row_count(),
        ensures
            final(self).is_valid(),
            final(self).capacity() == old(self).capacity(),
            final(self).max_level() == old(self).max_level(),
            final(self).row_count() == old(self).row_count() + picked.len(),
            forall|row: int|
                0 <= row < old(self).row_count() ==> #[trigger] final(self).has_value(row) == old(
                    self,
                ).has_value(row),
            forall|i: int|
                0 <= i < picked.len() ==> #[trigger] final(self).has_value(
                    old(self).row_count() + i,
                ) == page.has_value(first + (picked[i] - picked[0])),
    {
        let is_empty = self.marks.is_empty();
        if is_empty && page.have_all_values() {
            self.row_count += picked.len();
            return ;
        }
        proof {
            page.all_have_values_without_levels();
        }
        if is_empty {
            self.marks.append_run(true, self.row_count);
        }
        page.append_picked_marks(first, picked, &mut self.marks);
        self.row_count += picked.len();
    }

    /// The marks for a new column. There are none if all rows have a value.
    pub fn finish(self) -> (marks: Option<BitmapBuilder>)
        requires
            self.is_valid(),
        ensures
            marks matches Some(marks) ==> marks.values().len() == self.row_count(),
            forall|row: int| #[trigger] has_mark(marks, row) == self.has_value(row),
    {
        if self.marks.is_empty() {
            None
        } else {
            Some(self.marks)
        }
    }
}

} // verus!
