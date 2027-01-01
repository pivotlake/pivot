//! How Arrow holds the texts of a column.
//!
//! For each row, a column of texts has what Arrow calls a view, which is a `u128` here. That has
//! the length of the text, and the text itself if it has up to 12 bytes. A longer text is in one
//! of the buffers of the column, and its view has the number of that buffer and the place in it.
//! So a column can have the texts of a page without copying them.
//!
//! [`create_view`] is for one text, and [`create_text_column`] for the views of all rows.

#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::new_column::{has_mark, values_or_nulls};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(not(verus_only))]
use crate::pipeline::write_arrow::create_views;
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::ArrayRef;
#[cfg(not(verus_only))]
use arrow_array::builder::make_view;
#[cfg(not(verus_only))]
use arrow_array::types::{BinaryViewType, StringViewType};
use bytes::Bytes;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(not(verus_only))]
use std::hint::select_unpredictable;
use vstd::prelude::*;
#[cfg(verus_only)]
use vstd::utf8::valid_utf8;

/// Which bits are those of a text, for each length that a text in a view can have.
#[cfg(not(verus_only))]
static BYTES_OF_TEXT: [u128; MOST_BYTES_IN_VIEW as usize + 1] = {
    let mut masks = [0; MOST_BYTES_IN_VIEW as usize + 1];
    let mut len = 0;
    while len < masks.len() {
        masks[len] = (1 << (8 * len)) - 1;
        len += 1;
    }
    masks
};

verus! {

/// The most bytes that a text can have to be in its view.
pub const MOST_BYTES_IN_VIEW: u32 = 12;

/// The text of a view in a column whose buffers have these bytes. `None` if the view leads to a
/// place that they do not have.
pub uninterp spec fn text_of_view(view: u128, buffers: Seq<Seq<u8>>) -> Option<Seq<u8>>;

pub axiom fn zero_is_an_empty_text(buffers: Seq<Seq<u8>>)
    ensures
        text_of_view(0, buffers) == Some(Seq::<u8>::empty()),
;

/// A column can get more buffers.
pub axiom fn a_text_stays_with_more_buffers(view: u128, buffers: Seq<Seq<u8>>, more: Seq<Seq<u8>>)
    requires
        text_of_view(view, buffers) is Some,
    ensures
        text_of_view(view, buffers + more) == text_of_view(view, buffers),
;

/// What the buffers of a column have.
pub open spec fn bytes_of_buffers(buffers: Seq<Bytes>) -> Seq<Seq<u8>> {
    buffers.map_values(|buffer: Bytes| buffer_bytes(buffer))
}

/// The view of the `len` bytes from `start` on, for a column where `bytes` are the buffer with the
/// number `buffer`. That can be any number if the text is short enough to be in its view.
#[verifier::external_body]
#[inline(always)]
pub fn create_view(bytes: &[u8], start: usize, len: u32, buffer: u32) -> (view: u128)
    requires
        start + len <= bytes.len() <= u32::MAX,
    ensures
        forall|buffers: Seq<Seq<u8>>|
            len <= MOST_BYTES_IN_VIEW || buffer < buffers.len() && buffers[buffer as int] == bytes@
                ==> #[trigger] text_of_view(view, buffers) == Some(
                bytes@.subrange(start as int, start + len),
            ),
{
    trusted_body!({
        // SAFETY: `bytes` have at least `len` from `start` on.
        let text = unsafe { bytes.as_ptr().add(start) };
        if len > MOST_BYTES_IN_VIEW {
            // SAFETY: that is more than 4.
            let first = u32::from_le(unsafe { text.cast::<u32>().read_unaligned() });
            return len as u128
                | (first as u128) << 32
                | (buffer as u128) << 64
                | (start as u128) << 96;
        }
        if bytes.len() - start < size_of::<u128>() {
            return make_view(&bytes[start..start + len as usize], 0, 0);
        }
        // SAFETY: there are 16 bytes, as was just checked.
        let word = u128::from_le(unsafe { text.cast::<u128>().read_unaligned() });
        let after = u128::MAX << (8 * len);
        len as u128 | (word & !after) << 32
    })
}

/// Does the same without a branch for the length of the text. That takes less time if some texts
/// are in their views and others are not, as the processor cannot guess which ones are, and more
/// time otherwise.
#[verifier::external_body]
#[inline(always)]
pub fn create_view_of_any_length(bytes: &[u8], start: usize, len: u32, buffer: u32) -> (view: u128)
    requires
        start + len <= bytes.len() <= u32::MAX,
    ensures
        forall|buffers: Seq<Seq<u8>>|
            len <= MOST_BYTES_IN_VIEW || buffer < buffers.len() && buffers[buffer as int] == bytes@
                ==> #[trigger] text_of_view(view, buffers) == Some(
                bytes@.subrange(start as int, start + len),
            ),
{
    trusted_body!({
        if bytes.len() - start < size_of::<u128>() {
            return make_view(&bytes[start..start + len as usize], buffer, start as u32);
        }
        // SAFETY: there are 16 bytes, as was just checked.
        let word = unsafe { bytes.as_ptr().add(start).cast::<u128>().read_unaligned() };
        let text = u128::from_le(word) & BYTES_OF_TEXT[len.min(MOST_BYTES_IN_VIEW) as usize];
        let place = buffer as u64 | (start as u64) << 32;
        let last_half = select_unpredictable(len > MOST_BYTES_IN_VIEW, place, (text >> 32) as u64);
        len as u128 | (text as u32 as u128) << 32 | (last_half as u128) << 64
    })
}

/// Whether each row can be read, and has a text in UTF-8 if it is not NULL.
pub open spec fn are_texts(
    views: Seq<u128>,
    buffers: Seq<Seq<u8>>,
    marks: Option<BitmapBuilder>,
) -> bool {
    forall|row: int|
        0 <= row < views.len() ==> text_of_view(#[trigger] views[row], buffers) is Some && (
        has_mark(marks, row) ==> valid_utf8(text_of_view(views[row], buffers)->0))
}

/// A column of the texts of these views. A row without a mark is NULL.
#[verifier::external_body]
pub fn create_text_column(
    views: SlabColumn<u128>,
    buffers: Vec<Bytes>,
    marks: Option<BitmapBuilder>,
) -> (column: ArrayRef)
    requires
        marks matches Some(marks) ==> views.values().len() == marks.values().len(),
        are_texts(views.values(), bytes_of_buffers(buffers@), marks),
    ensures
        column.values() == values_or_nulls(
            views.values().map_values(
                |view: u128| Value::Text(text_of_view(view, bytes_of_buffers(buffers@))->0),
            ),
            marks,
        ),
        column.column_type() == Type::Utf8,
{
    // SAFETY: the views can be read, and have texts in UTF-8.
    trusted_body!(unsafe { create_views::<StringViewType>(views, buffers, marks) })
}

/// The same for values of any bytes.
#[verifier::external_body]
pub fn create_binary_column(
    views: SlabColumn<u128>,
    buffers: Vec<Bytes>,
    marks: Option<BitmapBuilder>,
) -> (column: ArrayRef)
    requires
        marks matches Some(marks) ==> views.values().len() == marks.values().len(),
        forall|row: int|
            0 <= row < views.values().len() ==> text_of_view(
                #[trigger] views.values()[row],
                bytes_of_buffers(buffers@),
            ) is Some,
    ensures
        column.values() == values_or_nulls(
            views.values().map_values(
                |view: u128| Value::Binary(text_of_view(view, bytes_of_buffers(buffers@))->0),
            ),
            marks,
        ),
        column.column_type() == Type::Binary,
{
    // SAFETY: the views can be read.
    trusted_body!(unsafe { create_views::<BinaryViewType>(views, buffers, marks) })
}

} // verus!
