//! The counts of services, in the memory of the ring.

#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, value_or_null};
use crate::pipeline::ring_memory::{RingTexts, RingVec, SlabAllocator};
use crate::pipeline::verified_operator::OperatorError;
#[cfg(verus_only)]
use crate::sql::value::Value;
use vstd::prelude::*;

verus! {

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

/// A list of [`ServiceCount`]s, each kept in three lists.
pub struct ServiceCounts {
    /// Has an empty text for NULL.
    services: RingTexts,
    has_service: RingVec<bool>,
    counts: RingVec<i64>,
}

impl View for ServiceCounts {
    type V = Seq<ServiceCount>;

    closed spec fn view(&self) -> Seq<ServiceCount> {
        Seq::new(
            self.counts@.len(),
            |i: int|
                ServiceCount {
                    service: if self.has_service@[i] {
                        Some(self.services@[i])
                    } else {
                        None
                    },
                    count: self.counts@[i],
                },
        )
    }
}

impl ServiceCounts {
    pub closed spec fn is_consistent(&self) -> bool {
        &&& self.services@.len() == self.counts@.len()
        &&& self.has_service@.len() == self.counts@.len()
    }

    pub fn create() -> (counts: Self)
        ensures
            counts.is_consistent(),
            counts@ == Seq::<ServiceCount>::empty(),
    {
        let counts = ServiceCounts {
            services: RingTexts::new(),
            has_service: RingVec::new(),
            counts: RingVec::new(),
        };
        assert(counts@ =~= Seq::empty());
        counts
    }

    pub fn len(&self) -> (len: usize)
        ensures
            len == self@.len(),
    {
        self.counts.len()
    }

    pub fn is_empty(&self) -> (is_empty: bool)
        ensures
            is_empty == (self@.len() == 0),
    {
        self.counts.is_empty()
    }

    pub fn service(&self, i: usize) -> (service: Option<&[u8]>)
        requires
            self.is_consistent(),
            i < self@.len(),
        ensures
            view_text(service) == self@[i as int].service,
            value_or_null(service) == text_value(self@[i as int].service),
    {
        if self.has_service.get(i) {
            Some(self.services.get(i))
        } else {
            None
        }
    }

    pub fn count(&self, i: usize) -> (count: i64)
        requires
            i < self@.len(),
        ensures
            count == self@[i as int].count,
    {
        self.counts.get(i)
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
        self.counts.set(i, count);
        assert(self@ =~= old(self)@.update(i as int, ServiceCount { count, ..old(self)@[i as int] }));
    }

    pub fn push(&mut self, allocator: &mut SlabAllocator, service: Option<&[u8]>, count: i64) -> (result:
        Result<(), OperatorError>)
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
        match service {
            Some(service) => self.services.push(allocator, service)?,
            None => self.services.push(allocator, &[])?,
        }
        self.has_service.push(allocator, service.is_some());
        self.counts.push(allocator, count);
        assert(self@ =~= old(self)@.push(ServiceCount { service: view_text(service), count }));
        Ok(())
    }
}

} // verus!
