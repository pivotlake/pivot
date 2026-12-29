//! The dictionary of a column, decoded. An operator that keeps it does not decode it again for each
//! range of the same row group.

#[cfg(verus_only)]
use super::held_values::ValueInColumn;
use super::page_values::{HeldValue, PageBuffer, StoredAs, ValuePlace};
#[cfg(verus_only)]
use super::page_values::{are_values_of, value_of_page};
#[cfg(verus_only)]
use super::value_reader::is_dictionary_of;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
use crate::scan::decoding::joined_buffers::join_buffers;
use crate::scan::decoding::value_tables::ValueTable;
#[cfg(verus_only)]
use crate::scan::page_encoding::ValueEncoding;
use crate::scan::stored_pages::is_same_buffer;
#[cfg(verus_only)]
use crate::scan::stored_pages::{buffer_bytes, joined};
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::memory::BUFFER_SIZE;
use parquet_engine::{DictionaryPage, PageBytes, PhysicalType};
use planner::types::Type;
use vstd::prelude::*;

verus! {

broadcast use group_ring_memory;

#[verifier::reject_recursive_types(T)]
pub struct OpenDictionary<T: HeldValue> {
    /// Those of the page in the file.
    page_buffers: Vec<Bytes>,
    physical_type: PhysicalType,
    values: ValueTable<T>,
    /// The buffer that a column needs if one of the texts is a longer one.
    text_buffer: Option<Bytes>,
}

/// How many values are read at once if they do not fit in a buffer of the ring.
const VALUES_AT_ONCE: usize = 1024;

impl<T: HeldValue> OpenDictionary<T> {
    pub closed spec fn is_valid(&self, column_type: Type) -> bool {
        &&& self.values.is_valid()
        &&& is_dictionary_of(
            self.values.values(),
            joined(self.page_buffers@),
            StoredAs { physical_type: self.physical_type, column_type: &column_type },
            self.buffers(),
        )
    }

    /// The bytes of the page.
    pub closed spec fn bytes(&self) -> Seq<u8> {
        joined(self.page_buffers@)
    }

    pub closed spec fn physical_type(&self) -> PhysicalType {
        self.physical_type
    }

    pub closed spec fn values(&self) -> Seq<T> {
        self.values.values()
    }

    /// The buffers that a column with the values has to start with.
    pub closed spec fn buffers(&self) -> Seq<Seq<u8>> {
        match self.text_buffer {
            Some(buffer) => seq![buffer_bytes(buffer)],
            None => Seq::empty(),
        }
    }

    /// Reads all values of `page`. Fails if there are less than it says.
    pub fn new(
        allocator: &mut SlabAllocator,
        page: &DictionaryPage,
        physical_type: PhysicalType,
        column_type: &Type,
    ) -> (result: Result<Self, UnaryError>)
        requires
            T::is_for(*column_type),
        ensures
            result matches Ok(dictionary) ==> {
                &&& dictionary.is_valid(*column_type)
                &&& dictionary.bytes() == joined(page.buffers@)
                &&& dictionary.physical_type() == physical_type
            },
    {
        let bytes = join_buffers(allocator, &page.buffers)?;
        let count = page.entry_count;
        let encoded = PageBytes::Plain(&page.buffers);
        let mut place = ValuePlace::new(allocator, encoded, &bytes, physical_type, count)?;
        let stored_as = StoredAs { physical_type, column_type };
        let fits_in_buffer = match count.checked_mul(size_of::<T>()) {
            Some(size) => size <= BUFFER_SIZE,
            None => false,
        };
        let (values, is_needed) = if fits_in_buffer {
            let mut values = create_slab_column(allocator, count)?;
            proof {
                T::can_be_any_bits();
            }
            let places = values.spare_mut(count);
            let buffer = PageBuffer { number: 0, earlier: Ghost(Seq::empty()) };
            let is_needed = T::read_values(&mut place, &bytes, stored_as, 0, places, buffer)?;
            let ghost read = places@;
            proof {
                assert(values.values() =~= read);
            }
            (ValueTable::InOneBuffer(values), is_needed)
        } else {
            read_many_values(allocator, &mut place, &bytes, stored_as, count)?
        };
        let ghost read = values.values();
        let text_buffer = if is_needed {
            Some(bytes)
        } else {
            None
        };
        let mut page_buffers: Vec<Bytes> = Vec::new();
        for i in 0..page.buffers.len()
            invariant
                page_buffers.len() == i,
                forall|j: int|
                    0 <= j < i ==> buffer_bytes(#[trigger] page_buffers[j]) == buffer_bytes(
                        page.buffers[j],
                    ),
        {
            page_buffers.push(page.buffers[i].clone());
        }
        proof {
            have_same_bytes(page_buffers@, page.buffers@);
            assert(Seq::<Seq<u8>>::empty().push(buffer_bytes(bytes)) =~= seq![buffer_bytes(bytes)]);
        }
        Ok(OpenDictionary { page_buffers, physical_type, values, text_buffer })
    }

    /// Whether this is the dictionary `page`.
    pub fn is_of(&self, page: &DictionaryPage, physical_type: PhysicalType) -> (is_same: bool)
        ensures
            is_same ==> {
                &&& self.bytes() == joined(page.buffers@)
                &&& self.physical_type() == physical_type
            },
    {
        if self.physical_type != physical_type || self.page_buffers.len() != page.buffers.len() {
            return false;
        }
        for i in 0..page.buffers.len()
            invariant
                self.page_buffers.len() == page.buffers.len(),
                forall|j: int|
                    0 <= j < i ==> buffer_bytes(#[trigger] self.page_buffers[j]) == buffer_bytes(
                        page.buffers[j],
                    ),
        {
            if !is_same_buffer(&self.page_buffers[i], &page.buffers[i]) {
                return false;
            }
        }
        proof {
            have_same_bytes(self.page_buffers@, page.buffers@);
        }
        true
    }

    pub fn get_values(&self) -> (values: &ValueTable<T>)
        ensures
            values.values() == self.values(),
            forall|column_type: Type| #[trigger]
                self.is_valid(column_type) ==> values.is_valid() && is_dictionary_of(
                    self.values(),
                    self.bytes(),
                    StoredAs { physical_type: self.physical_type(), column_type: &column_type },
                    self.buffers(),
                ),
    {
        &self.values
    }

    /// The buffers that a column with the values has to start with.
    pub fn create_buffers(&self) -> (buffers: Vec<Bytes>)
        ensures
            bytes_of_buffers(buffers@) == self.buffers(),
    {
        let mut buffers = Vec::new();
        if let Some(buffer) = &self.text_buffer {
            buffers.push(buffer.clone());
        }
        proof {
            assert(bytes_of_buffers(buffers@) =~= self.buffers());
        }
        buffers
    }
}

/// Reads `count` values that do not fit in one buffer of the ring.
fn read_many_values<T: HeldValue>(
    allocator: &mut SlabAllocator,
    place: &mut ValuePlace,
    bytes: &[u8],
    stored_as: StoredAs<'_>,
    count: usize,
) -> (result: Result<(ValueTable<T>, bool), UnaryError>)
    requires
        old(place).is_at(bytes@, stored_as.physical_type, 0),
        old(place).encoding() == ValueEncoding::Plain,
        T::is_for(*stored_as.column_type),
    ensures
        result matches Ok((values, is_needed)) ==> {
            &&& values.is_valid()
            &&& is_dictionary_of(
                values.values(),
                bytes@,
                stored_as,
                if is_needed {
                    seq![bytes@]
                } else {
                    Seq::empty()
                },
            )
        },
{
    if count > u32::MAX as usize {
        return Err(create_error("a dictionary has more values than positions can say"));
    }
    proof {
        T::can_be_any_bits();
    }
    let mut values = allocator.create_multi_slab_buffer::<T>(count, false);
    let mut read = [T::create_zero();VALUES_AT_ONCE];
    let read: &mut [T] = &mut read;
    let buffer = PageBuffer { number: 0, earlier: Ghost(Seq::empty()) };
    let mut is_needed = false;
    let mut done = 0;
    let ghost no_buffers = Seq::<Seq<u8>>::empty();
    let ghost one_buffer = seq![bytes@];
    proof {
        assert(no_buffers.push(bytes@) =~= one_buffer);
        assert(no_buffers + one_buffer =~= one_buffer);
    }
    while done < count
        invariant
            done <= count == values.values().len() <= u32::MAX,
            read.len() == VALUES_AT_ONCE,
            place.is_at(bytes@, stored_as.physical_type, done as nat),
            place.encoding() == ValueEncoding::Plain,
            T::is_for(*stored_as.column_type),
            buffer.number == 0,
            buffer.earlier@ == no_buffers,
            no_buffers == Seq::<Seq<u8>>::empty(),
            no_buffers.push(bytes@) == one_buffer,
            no_buffers + one_buffer == one_buffer,
            is_dictionary_of(values.values().take(done as int), bytes@, stored_as, one_buffer),
            is_needed || is_dictionary_of(
                values.values().take(done as int),
                bytes@,
                stored_as,
                no_buffers,
            ),
        decreases count - done,
    {
        let next_count = if count - done < VALUES_AT_ONCE {
            count - done
        } else {
            VALUES_AT_ONCE
        };
        let ghost before = values.values();
        let (next, _) = read.split_at_mut(next_count);
        let is_buffer_needed = T::read_values(place, bytes, stored_as, done, next, buffer)?;
        for i in 0..next_count
            invariant
                next.len() == next_count,
                done + next_count <= values.values().len() == before.len(),
                before.len() <= u32::MAX,
                forall|k: int|
                    0 <= k < values.values().len() ==> #[trigger] values.values()[k] == if done <= k
                        < done + i {
                        next[k - done]
                    } else {
                        before[k]
                    },
        {
            values[done + i] = next[i];
        }
        proof {
            let all = values.values().take(done + next_count);
            let buffers = buffer.buffers(bytes@, is_buffer_needed);
            assert forall|k: int|
                #![trigger all[k]]
                0 <= k < done + next_count implies {
                let value = value_of_page(bytes@, ValueEncoding::Plain, stored_as, 0 + k);
                &&& value is Some
                &&& all[k].value_in(*stored_as.column_type, one_buffer) == value
                &&& is_needed || is_buffer_needed || all[k].value_in(
                    *stored_as.column_type,
                    no_buffers,
                ) == value
            } by {
                if k < done {
                    assert(all[k] == before.take(done as int)[k]);
                } else {
                    let read_value = next@[k - done];
                    assert(all[k] == read_value);
                    assert(done + (k - done) == 0 + k);
                    read_value.stays_with_more_buffers(no_buffers, one_buffer);
                    assert(read_value.value_in(*stored_as.column_type, buffers) is Some);
                    assert(read_value.value_in(*stored_as.column_type, no_buffers + one_buffer)
                        == read_value.value_in(*stored_as.column_type, one_buffer));
                }
            }
        }
        if is_buffer_needed {
            is_needed = true;
        }
        done += next_count;
    }
    proof {
        assert(values.values().take(count as int) =~= values.values());
    }
    Ok((ValueTable::InSeveral(values, count), is_needed))
}

proof fn have_same_bytes(left: Seq<Bytes>, right: Seq<Bytes>)
    requires
        left.len() == right.len(),
        forall|i: int|
            0 <= i < left.len() ==> buffer_bytes(#[trigger] left[i]) == buffer_bytes(right[i]),
    ensures
        joined(left) == joined(right),
{
    assert(left.map_values(|buffer: Bytes| buffer_bytes(buffer)) =~= right.map_values(
        |buffer: Bytes| buffer_bytes(buffer),
    ));
}

} // verus!
