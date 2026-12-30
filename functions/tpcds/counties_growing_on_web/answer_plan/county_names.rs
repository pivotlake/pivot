//! The names of counties, each with a number. The names are numbered in the order in which they
//! are first looked for.

use dispatch::UnaryError;
use sql_semantics::pipeline::bytes::{are_same_bytes, hash_bytes};
use sql_semantics::pipeline::operator::create_error;
use vstd::prelude::*;

verus! {

/// How many places there are in which the number of a name is looked for first.
const HINT_COUNT: usize = 65536;

/// How many of these places are tried for one name.
const TRY_COUNT: usize = 4;

/// How many names there can be.
pub const MAX_NAME_COUNT: usize = 0x1000_0000;

/// Whether no two of the names are the same.
pub open spec fn are_different_names(names: Seq<Seq<u8>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < names.len() ==> #[trigger] names[i] != #[trigger] names[j]
}

/// The bytes of each name.
pub open spec fn bytes_of_names(names: Seq<Vec<u8>>) -> Seq<Seq<u8>> {
    names.map_values(|name: Vec<u8>| name@)
}

/// Names of counties, each with a number: the names are numbered in the order in which they
/// were added, from 0.
pub struct CountyNames {
    names: Vec<Vec<u8>>,
    /// The number of a name plus one, at one of the places that the hash of the name gives, or 0
    /// if no name is at a place. Not every name has a place.
    hints: Vec<u32>,
}

/// The bytes of a name.
pub fn read_name(name: &Vec<u8>) -> (bytes: &[u8])
    ensures
        bytes@ == name@,
{
    name.as_slice()
}

impl CountyNames {
    /// The names, by their numbers.
    pub closed spec fn names(&self) -> Seq<Seq<u8>> {
        bytes_of_names(self.names@)
    }

    pub closed spec fn invariant(&self) -> bool {
        &&& self.hints.len() == HINT_COUNT
        &&& self.names.len() <= MAX_NAME_COUNT
        &&& are_different_names(self.names())
    }

    /// No two names are the same.
    pub proof fn names_are_different(&self)
        requires
            self.invariant(),
        ensures
            are_different_names(self.names()),
            self.names().len() <= MAX_NAME_COUNT,
    {
    }

    /// No names.
    pub fn new() -> (names: Self)
        ensures
            names.invariant(),
            names.names().len() == 0,
    {
        let mut hints: Vec<u32> = Vec::with_capacity(HINT_COUNT);
        for i in 0..HINT_COUNT
            invariant
                hints.len() == i,
        {
            hints.push(0);
        }
        CountyNames { names: Vec::new(), hints }
    }

    pub fn count(&self) -> (count: usize)
        requires
            self.invariant(),
        ensures
            count == self.names().len(),
            count <= MAX_NAME_COUNT,
    {
        self.names.len()
    }

    /// The names themselves.
    pub fn take_names(self) -> (names: Vec<Vec<u8>>)
        requires
            self.invariant(),
        ensures
            bytes_of_names(names@) == self.names(),
            are_different_names(bytes_of_names(names@)),
            names.len() <= MAX_NAME_COUNT,
    {
        self.names
    }

    pub fn read(&self, number: usize) -> (name: &[u8])
        requires
            number < self.names().len(),
        ensures
            name@ == self.names()[number as int],
    {
        read_name(&self.names[number])
    }

    /// The number of a name, which gets the next number if it is a new one. Fails if there are
    /// too many names.
    pub fn find_or_add(&mut self, name: &[u8]) -> (number: Result<u32, UnaryError>)
        requires
            old(self).invariant(),
        ensures
            number matches Ok(number) ==> {
                &&& final(self).invariant()
                &&& number < final(self).names().len()
                &&& final(self).names()[number as int] == name@
                &&& old(self).names().is_prefix_of(final(self).names())
                &&& final(self).names().len() <= old(self).names().len() + 1
                &&& final(self).names().len() <= MAX_NAME_COUNT
                &&& final(self).names().len() == old(self).names().len() + 1 ==> number == old(
                    self,
                ).names().len()
            },
    {
        let ghost before = *self;
        let hash = hash_bytes(name);
        let first_place = (hash % HINT_COUNT as u64) as usize;
        let mut empty_place: Option<usize> = None;
        for step in 0..TRY_COUNT
            invariant
                *self == before,
                self.invariant(),
                first_place < HINT_COUNT,
                empty_place matches Some(place) ==> place < HINT_COUNT,
        {
            let place = (first_place + step) % HINT_COUNT;
            let hint = self.hints[place];
            if hint == 0 {
                if empty_place.is_none() {
                    empty_place = Some(place);
                }
            } else {
                let number = (hint - 1) as usize;
                if number < self.names.len() && are_same_bytes(read_name(&self.names[number]), name) {
                    return Ok(hint - 1);
                }
            }
        }
        let count = self.names.len();
        for number in 0..count
            invariant
                *self == before,
                self.invariant(),
                count == self.names.len(),
                forall|other: int| 0 <= other < number ==> #[trigger] self.names()[other] != name@,
        {
            if are_same_bytes(read_name(&self.names[number]), name) {
                return Ok(number as u32);
            }
        }
        if count >= MAX_NAME_COUNT {
            return Err(create_error("there are too many counties"));
        }
        let mut copy: Vec<u8> = Vec::with_capacity(name.len());
        for i in 0..name.len()
            invariant
                copy@ == name@.take(i as int),
        {
            copy.push(name[i]);
            assert(name@.take(i + 1) =~= name@.take(i as int).push(name@[i as int]));
        }
        assert(name@.take(name@.len() as int) =~= name@);
        self.names.push(copy);
        let place = match empty_place {
            Some(place) => place,
            None => first_place,
        };
        self.hints[place] = (count + 1) as u32;
        proof {
            assert(self.names() =~= before.names().push(name@));
        }
        Ok(count as u32)
    }
}

} // verus!
