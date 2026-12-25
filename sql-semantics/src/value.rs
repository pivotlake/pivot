//! The values, rows and tables a query works on.

use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// One SQL value.
pub enum Value {
    Null,
    Boolean(bool),
    /// An integer of any width.
    Integer(int),
    /// Text, as its UTF-8 bytes.
    Text(Seq<u8>),
    /// A point in time, in nanoseconds since the start of 1970 in UTC.
    Timestamp(int),
}

/// The values of a row, by column index.
pub type Row = Seq<Value>;

/// The rows of a table or of an operator's output. A row can be there more than
/// once, and the rows are in no order.
pub type Rows = Multiset<Row>;

/// Whether `left` sorts before `right`, comparing byte by byte. A text sorts
/// before every longer text that starts with it.
pub open spec fn is_text_before(left: Seq<u8>, right: Seq<u8>) -> bool
    decreases left.len(),
{
    if left.len() == 0 || right.len() == 0 {
        left.len() < right.len()
    } else if left[0] != right[0] {
        left[0] < right[0]
    } else {
        is_text_before(left.drop_first(), right.drop_first())
    }
}

} // verus!
