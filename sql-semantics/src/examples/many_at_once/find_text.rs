//! Searches a text. Most places in it are ruled out by comparing two bytes at many places at
//! once: the first and the last one of the searched text.

use crate::examples::many_at_once::processor::{STEP, skip_places};
use crate::pipeline::bytes::are_same_bytes;
#[cfg(verus_only)]
use crate::sql::text::{TextPlace, has_text, is_at};
#[cfg(verus_only)]
use crate::sql::value::Value;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// Whether both bytes are there for a text of `distance + 1` bytes that starts at `place`.
pub open spec fn can_start_at(
    text: Seq<u8>,
    place: int,
    first: u8,
    last: u8,
    distance: int,
) -> bool {
    text[place] == first && text[place + distance] == last
}

/// What `text LIKE '%searched%'` gives, if `searched` has no `%` and no `_`.
pub fn contains_text(text: &[u8], searched: &[u8]) -> (is_found: bool)
    ensures
        Value::Boolean(is_found) == has_text(
            Value::Text(text@),
            TextPlace::Anywhere,
            Value::Text(searched@),
        ),
{
    if searched.is_empty() {
        assert(text@.subrange(0, 0) =~= searched@);
        assert(is_at(text@, 0, searched@));
        return true;
    }
    if searched.len() > text.len() {
        return false;
    }
    let distance = searched.len() - 1;
    let last_place = text.len() - searched.len();
    let (first, last) = (searched[0], searched[distance]);
    let mut place: usize = 0;
    while place <= last_place
        invariant
            0 < searched.len() <= text.len(),
            distance == searched.len() - 1,
            last_place == text.len() - searched.len(),
            first == searched[0] && last == searched[distance as int],
            place <= last_place + 1,
            forall|earlier: int| 0 <= earlier < place ==> !#[trigger] is_at(text@, earlier, searched@),
        decreases last_place + 1 - place,
    {
        let mut skipped = 0;
        if last_place - place >= STEP {
            skipped = skip_places(text, place, first, last, distance);
        }
        proof {
            assert forall|earlier: int| 0 <= earlier < place + skipped implies !#[trigger] is_at(
                text@,
                earlier,
                searched@,
            ) by {
                let there = text@.subrange(earlier, earlier + searched.len());
                if place <= earlier && is_at(text@, earlier, searched@) {
                    assert(there[0] == text[earlier] && there[distance as int] == text[earlier + distance]);
                    assert(can_start_at(text@, earlier, first, last, distance as int));
                }
            }
        }
        if skipped == STEP {
            // The next step can begin before the processor knows that this one found nothing. With
            // `skipped` it would have to wait.
            place += STEP;
        } else {
            place += skipped;
            let there = slice_subrange(text, place, place + searched.len());
            if are_same_bytes(there, searched) {
                assert(is_at(text@, place as int, searched@));
                return true;
            }
            place += 1;
        }
    }
    false
}

} // verus!
