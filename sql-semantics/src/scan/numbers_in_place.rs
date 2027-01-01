//! Uses the numbers in a page where they are, without copying them first.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
#[cfg(verus_only)]
use crate::sql::float::{float_of_bits, single_of_bits};
use bytes::Bytes;
#[cfg(not(verus_only))]
use std::cfg;
use std::marker::PhantomData;
use vstd::prelude::*;

verus! {

/// Numbers that are one after the other in a buffer, in the same form as in the memory of the
/// processor.
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct NumbersInPlace<T> {
    buffer: Bytes,
    count: usize,
    numbers: PhantomData<T>,
}

impl<T> NumbersInPlace<T> {
    pub uninterp spec fn values(&self) -> Seq<T>;

    #[verifier::external_body]
    #[inline(always)]
    pub fn as_slice(&self) -> (values: &[T])
        ensures
            values@ == self.values(),
    {
        // SAFETY: `find` has checked that there are so many, and that they are aligned. They can
        // have any bits, and the buffer keeps them where they are.
        trusted_body!(unsafe {
            std::slice::from_raw_parts(self.buffer.as_ptr().cast::<T>(), self.count)
        })
    }
}

} // verus!
macro_rules! find_numbers_in_place {
    ($(($number:ident: $len:literal, |$bits:ident| $value:expr),)+) => {
        $(verus! {

        impl NumbersInPlace<$number> {
            /// The first `count` numbers of `buffer`. There are none if it has less of them, or if
            /// it starts at an address where the processor cannot have such a number.
            #[verifier::external_body]
            pub fn find(buffer: &Bytes, count: usize) -> (found: Option<NumbersInPlace<$number>>)
                ensures
                    found matches Some(numbers) ==> {
                        let bytes = buffer_bytes(*buffer);
                        &&& numbers.values().len() == count
                        &&& $len * count <= bytes.len()
                        &&& forall|i: int|
                            0 <= i < count ==> #[trigger] numbers.values()[i] == {
                                let $bits = number_of(bytes.subrange($len * i, $len * i + $len));
                                $value
                            }
                    },
            {
                trusted_body!({
                    let are_there = count <= buffer.len() / size_of::<$number>();
                    let are_aligned = buffer.as_ptr().cast::<$number>().is_aligned();
                    (cfg!(target_endian = "little") && are_there && are_aligned).then(
                        || NumbersInPlace { buffer: buffer.clone(), count, numbers: PhantomData },
                    )
                })
            }
        }

        } // verus!
        )+
    };
}

find_numbers_in_place! {
    (i32: 4, |bits| bits as u32 as i32),
    (u32: 4, |bits| bits as u32),
    (f32: 4, |bits| single_of_bits(bits as u32)),
    (i64: 8, |bits| bits as u64 as i64),
    (u64: 8, |bits| bits as u64),
    (f64: 8, |bits| float_of_bits(bits as u64)),
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bytes that start at an address which each type of number can have.
    fn create_buffer() -> Bytes {
        let mut bytes = [0_u64; 5].map(u64::to_le_bytes).concat();
        bytes.extend((0..64).map(|i: u8| i.wrapping_mul(37) ^ 0x81));
        bytes.extend([0xff; 8]);
        let buffer = Bytes::from(bytes);
        let left_out = buffer.as_ptr().align_offset(align_of::<u64>());
        buffer.slice(left_out..)
    }

    macro_rules! test_numbers {
        ($(($test:ident, $number:ident: $bits:ident),)+) => {
            $(
                #[test]
                fn $test() {
                    let buffer = create_buffer();
                    let (numbers, _) = buffer.as_chunks();
                    let read = numbers.iter().map(|bytes| $bits::from_le_bytes(*bytes));
                    let expected = Vec::from_iter(read);

                    let all = NumbersInPlace::<$number>::find(&buffer, expected.len()).unwrap();
                    let two = NumbersInPlace::<$number>::find(&buffer, 2).unwrap();
                    let too_many = NumbersInPlace::<$number>::find(&buffer, expected.len() + 1);
                    let unaligned = NumbersInPlace::<$number>::find(&buffer.slice(1..), 2);

                    let bytes = all.as_slice().iter().map(|number| number.to_ne_bytes());
                    assert!(bytes.map($bits::from_ne_bytes).eq(expected));
                    assert_eq!(two.as_slice().len(), 2);
                    assert!(too_many.is_none() && unaligned.is_none());
                }
            )+
        };
    }

    test_numbers! {
        (finds_i32, i32: u32),
        (finds_u32, u32: u32),
        (finds_f32, f32: u32),
        (finds_i64, i64: u64),
        (finds_u64, u64: u64),
        (finds_f64, f64: u64),
    }

    #[test]
    fn keeps_the_numbers_if_the_buffer_is_dropped() {
        let buffer = create_buffer();
        let expected = NumbersInPlace::<u64>::find(&buffer, 8)
            .unwrap()
            .as_slice()
            .to_vec();

        let numbers = NumbersInPlace::<u64>::find(&buffer, 8).unwrap();
        drop(buffer);

        assert_eq!(numbers.as_slice(), expected);
    }
}
