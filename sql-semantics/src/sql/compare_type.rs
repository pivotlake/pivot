//! The comparisons of SQL.

use vstd::prelude::*;

verus! {

/// `compare` in `expression` says when each of them is true.
#[derive(Debug, Clone, Copy)]
pub enum CompareType {
    Equal,
    NotEqual,
    Less,
    Greater,
    LessEqual,
    GreaterEqual,
}

} // verus!
