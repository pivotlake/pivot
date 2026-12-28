//! The counts of services, in the memory of the ring.

#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, value_or_null};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, group_ring_memory};
#[cfg(verus_only)]
use crate::sql::value::Value;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use dispatch::memory::MultiSlabBuffer;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

broadcast use group_ring_memory;

pub ghost struct ServiceCount {
    /// The name in UTF-8. `None` is NULL.
    pub service: Option<Seq<u8>>,
    pub count: i64,
}

pub open spec fn text_value(text: Option<Seq<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text),
        None => Value::Null,
    }
}

pub open spec fn view_text(text: Option<&[u8]>) -> Option<Seq<u8>> {
    match text {
        Some(text) => Some(text@),
        None => None,
    }
}

/// How many bytes of names go next to each other, unless a single one has more.
const BLOCK_LEN: usize = 64 * 1024;

/// Stands for the block of a service that is NULL.
const NO_BLOCK: u32 = u32::MAX;

/// The names of services.
struct Names {
    blocks: Vec<SlabColumn<u8>>,
    /// How many more bytes the last block has room for.
    bytes_left: usize,
}

/// The block that a name is in, its first byte there, and the one after its last byte.
type NamePlace = [u32; 3];

impl Names {
    spec fn is_consistent(&self) -> bool {
        self.blocks.len() > 0 ==> self.blocks@.last().values().len() + self.bytes_left
            <= self.blocks@.last().capacity()
    }

    spec fn has(&self, place: NamePlace) -> bool {
        place[0] != NO_BLOCK ==> {
            &&& place[0] < self.blocks.len()
            &&& place[1] <= place[2] <= self.blocks@[place[0] as int].values().len()
        }
    }

    spec fn name_at(&self, place: NamePlace) -> Option<Seq<u8>> {
        if place[0] == NO_BLOCK {
            None
        } else {
            Some(
                self.blocks@[place[0] as int].values().subrange(place[1] as int, place[2] as int),
            )
        }
    }

    /// Whether every name is still where it was in `earlier`.
    spec fn has_all_of(&self, earlier: Names) -> bool {
        forall|place: NamePlace| #[trigger]
            earlier.has(place) ==> self.has(place) && self.name_at(place) == earlier.name_at(place)
    }

    fn read(&self, place: NamePlace) -> (name: Option<&[u8]>)
        requires
            self.has(place),
        ensures
            view_text(name) == self.name_at(place),
    {
        let [block, start, end] = place;
        if block == NO_BLOCK {
            return None;
        }
        let bytes = self.blocks[block as usize].as_slice();
        Some(slice_subrange(bytes, start as usize, end as usize))
    }

    /// Copies `name`. Fails if it is longer than a buffer of the ring.
    fn add(&mut self, allocator: &mut SlabAllocator, name: Option<&[u8]>) -> (result: Result<
        NamePlace,
        UnaryError,
    >)
        requires
            old(self).is_consistent(),
        ensures
            result matches Ok(place) ==> {
                &&& final(self).is_consistent()
                &&& final(self).has_all_of(*old(self))
                &&& final(self).has(place)
                &&& final(self).name_at(place) == view_text(name)
            },
    {
        let Some(name) = name else {
            return Ok([NO_BLOCK, 0, 0]);
        };
        if name.len() > self.bytes_left || self.blocks.is_empty() {
            let len = if name.len() > BLOCK_LEN {
                name.len()
            } else {
                BLOCK_LEN
            };
            self.blocks.push(create_slab_column(allocator, len)?);
            self.bytes_left = len;
        }
        let block = self.blocks.len() - 1;
        let start = self.blocks[block].len();
        let Some(end) = start.checked_add(name.len()) else {
            return Err(create_error("the names of services are too long"));
        };
        if block >= NO_BLOCK as usize || end > u32::MAX as usize {
            return Err(create_error("the names of services are too long"));
        }
        let ghost before = *self;
        self.blocks[block].spare_mut(name.len()).copy_from_slice(name);
        self.bytes_left -= name.len();
        let place = [block as u32, start as u32, end as u32];
        proof {
            let bytes = self.blocks@[block as int].values();
            assert(bytes == before.blocks@[block as int].values() + name@);
            assert(bytes.subrange(start as int, end as int) =~= name@);
            assert forall|place: NamePlace| #[trigger] before.has(place) implies self.has(place)
                && self.name_at(place) == before.name_at(place) by {
                if place[0] == block {
                    assert(bytes.subrange(place[1] as int, place[2] as int)
                        =~= before.blocks@[block as int].values().subrange(
                        place[1] as int,
                        place[2] as int,
                    ));
                }
            }
            assert forall|place: NamePlace| #[trigger] old(self).has(place) implies self.has(place)
                && self.name_at(place) == old(self).name_at(place) by {
                assert(before.has(place));
                assert(before.name_at(place) == old(self).name_at(place));
            }
        }
        Ok(place)
    }
}

/// A list of [`ServiceCount`]s.
pub struct ServiceCounts {
    names: Names,
    /// Where the name of each service is, and its count. Those after the first `len` can be any.
    items: MultiSlabBuffer<(NamePlace, i64)>,
    len: usize,
    capacity: usize,
}

impl View for ServiceCounts {
    type V = Seq<ServiceCount>;

    closed spec fn view(&self) -> Seq<ServiceCount> {
        Seq::new(
            self.len as nat,
            |i: int|
                {
                    let (place, count) = self.items.values()[i];
                    ServiceCount { service: self.names.name_at(place), count }
                },
        )
    }
}

impl ServiceCounts {
    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.names.is_consistent()
        &&& self.len <= self.capacity == self.items.values().len()
        &&& 0 < self.capacity <= u32::MAX
        &&& forall|i: int|
            0 <= i < self.len ==> self.names.has((#[trigger] self.items.values()[i]).0)
    }

    pub fn new(allocator: &mut SlabAllocator) -> (counts: Self)
        ensures
            counts.is_consistent(),
            counts@ == Seq::<ServiceCount>::empty(),
    {
        let capacity = 16;
        let counts = ServiceCounts {
            names: Names { blocks: Vec::new(), bytes_left: 0 },
            items: allocator.create_multi_slab_buffer(capacity, false),
            len: 0,
            capacity,
        };
        assert(counts@ =~= Seq::empty());
        counts
    }

    pub fn len(&self) -> (len: usize)
        ensures
            len == self@.len(),
    {
        self.len
    }

    pub fn is_empty(&self) -> (is_empty: bool)
        ensures
            is_empty == (self@.len() == 0),
    {
        self.len == 0
    }

    pub fn service(&self, i: usize) -> (service: Option<&[u8]>)
        requires
            self.is_consistent(),
            i < self@.len(),
        ensures
            view_text(service) == self@[i as int].service,
            value_or_null(service) == text_value(self@[i as int].service),
    {
        let (place, _) = self.items[i];
        self.names.read(place)
    }

    pub fn count(&self, i: usize) -> (count: i64)
        requires
            self.is_consistent(),
            i < self@.len(),
        ensures
            count == self@[i as int].count,
    {
        let (_, count) = self.items[i];
        count
    }

    pub fn set_count(&mut self, i: usize, count: i64)
        requires
            old(self).is_consistent(),
            i < old(self)@.len(),
        ensures
            final(self).is_consistent(),
            final(self)@ == old(self)@.update(
                i as int,
                ServiceCount { count, ..old(self)@[i as int] },
            ),
    {
        self.items[i].1 = count;
        assert(self@ =~= old(self)@.update(i as int, ServiceCount { count, ..old(self)@[i as int] }));
    }

    pub fn push(&mut self, allocator: &mut SlabAllocator, service: Option<&[u8]>, count: i64) -> (result:
        Result<(), UnaryError>)
        requires
            old(self).is_consistent(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self)@ == old(self)@.push(
                    ServiceCount { service: view_text(service), count },
                )
            },
    {
        if self.len == self.capacity {
            self.double_capacity(allocator)?;
        }
        let ghost before = *self;
        let place = self.names.add(allocator, service)?;
        self.items[self.len] = (place, count);
        self.len += 1;
        proof {
            assert forall|i: int| 0 <= i < before.len implies self.names.has(
                (#[trigger] self.items.values()[i]).0,
            ) && self@[i] == before@[i] by {
                assert(before.names.has(before.items.values()[i].0));
            }
            assert(self@ =~= before@.push(ServiceCount { service: view_text(service), count }));
        }
        Ok(())
    }

    fn double_capacity(&mut self, allocator: &mut SlabAllocator) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_consistent(),
        ensures
            result is Ok ==> {
                &&& final(self).is_consistent()
                &&& final(self)@ == old(self)@
                &&& final(self).capacity == 2 * old(self).capacity
            },
    {
        if self.capacity > (u32::MAX / 2) as usize {
            return Err(create_error("too many services"));
        }
        let capacity = self.capacity * 2;
        let mut items = allocator.create_multi_slab_buffer(capacity, false);
        for i in 0..self.len
            invariant
                self.is_consistent(),
                items.values().len() == capacity == 2 * self.capacity,
                forall|j: int|
                    0 <= j < i ==> #[trigger] items.values()[j] == self.items.values()[j],
        {
            items[i] = self.items[i];
        }
        self.items = items;
        self.capacity = capacity;
        proof {
            assert(self@ =~= old(self)@);
            assert forall|i: int| 0 <= i < self.len implies self.names.has(
                (#[trigger] self.items.values()[i]).0,
            ) by {
                assert(old(self).names.has(old(self).items.values()[i].0));
            }
        }
        Ok(())
    }
}

} // verus!
