//! Reads the texts of selected rows if most of these follow each other. A page has the length of
//! each text before it, so all of them have to be passed to find the later ones.

#[cfg(verus_only)]
use super::selected_rows::are_neighbors;
use super::selected_rows::count_neighbors;
#[cfg(verus_only)]
use super::selected_rows::positions_are_apart;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
#[cfg(verus_only)]
use crate::scan::decoding::picked_texts::picked_text;
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::texts::{
    a_text_stays, has_buffers_of, has_buffers_of_all_before, is_view_of, keeps_buffers,
};
use crate::scan::decoding::texts::{read_texts, skip_texts};
#[cfg(verus_only)]
use crate::scan::page_encoding::{text_at, text_start};
use bytes::Bytes;
use dispatch::UnaryError;
use vstd::prelude::*;

verus! {

/// Creates the views of the texts for the rows at `picked`, where the first of them has the text at
/// `first`, for a column with these `buffers`. That text starts at `start`. Returns where the text
/// after the last one starts. Fails if there are less texts.
///
/// The column gets the buffers of `bytes` that have its longer texts.
pub fn read_text_stretches(
    bytes: &SplitBytes,
    start: usize,
    picked: &[u32],
    places: &mut [u128],
    buffers: &mut Vec<Bytes>,
    first: usize,
) -> (result: Result<usize, UnaryError>)
    requires
        text_start(bytes.bytes(), first as nat) == Some(start as nat),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(end) ==> {
            let all = bytes.bytes();
            let buffers_after = bytes_of_buffers(final(buffers)@);
            let row_count = picked[picked.len() - 1] - picked[0] + 1;
            &&& text_start(all, (first + row_count) as nat) == Some(end as nat)
            &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_view_of(
                    #[trigger] final(places)[i],
                    text_at(all, picked_text(first as nat, picked@, i)),
                    buffers_after,
                )
        },
{
    let ghost all = bytes.bytes();
    let ghost first_buffers = bytes_of_buffers(buffers@);
    let len = picked.len();
    let mut next = start;
    let mut done = 0;
    proof {
        keeps_buffers(first_buffers);
    }
    while done < len
        invariant
            all == bytes.bytes(),
            done <= len == picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            text_start(
                all,
                if done < len {
                    picked_text(first as nat, picked@, done as int)
                } else {
                    picked_text(first as nat, picked@, len - 1) + 1
                },
            ) == Some(next as nat),
            has_buffers_of(bytes_of_buffers(buffers@), first_buffers),
            first_buffers == bytes_of_buffers(old(buffers)@),
            forall|i: int|
                0 <= i < done ==> is_view_of(
                    #[trigger] places[i],
                    text_at(all, picked_text(first as nat, picked@, i)),
                    bytes_of_buffers(buffers@),
                ),
        decreases len - done,
    {
        let count = count_neighbors(picked, done, len - done);
        let ghost earlier = places@;
        let ghost buffers_before = bytes_of_buffers(buffers@);
        let ghost first_here = picked_text(first as nat, picked@, done as int);
        let (_, rest) = places.split_at_mut(done);
        let (places_here, _) = rest.split_at_mut(count);
        proof {
            positions_are_apart(picked@, 0, done as int);
        }
        next = read_texts(bytes, next, places_here, buffers, Ghost(first_here as int))?;
        proof {
            let buffers = bytes_of_buffers(buffers@);
            has_buffers_of_all_before(buffers, buffers_before, first_buffers);
            assert forall|i: int| 0 <= i < done + count implies is_view_of(
                #[trigger] places[i],
                text_at(all, picked_text(first as nat, picked@, i)),
                buffers,
            ) by {
                if i < done {
                    assert(places[i] == earlier[i]);
                    a_text_stays(places[i], buffers_before, buffers);
                } else {
                    assert(places[i] == places_here[i - done]);
                    assert(picked[done + (i - done)] == picked[done as int] + (i - done));
                }
            }
            let last = done + (count - 1);
            assert(picked[done + (count - 1)] == picked[done as int] + (count - 1));
            assert(picked_text(first as nat, picked@, last) + 1 == first_here + count);
        }
        done += count;
        if done < len {
            proof {
                assert(picked[done - 1] < picked[done as int]);
            }
            let left_out = (picked[done] - picked[done - 1]) as usize - 1;
            next = skip_texts(bytes, next, left_out, Ghost(first_here + count))?;
        }
    }
    Ok(next)
}

} // verus!
