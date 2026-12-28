//! [`Parameter`]: a value that is only known when the plan runs.

use crate::types::Type;
use std::fmt::{self, Display};

/// A parameter of the statement, written as `?` or as `$1`.
#[derive(Debug, Clone)]
pub struct Parameter {
    /// Which parameter of the statement this is, counted from 0.
    pub index: usize,
    pub parameter_type: Type,
}

impl Display for Parameter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "${}:{}", self.index + 1, self.parameter_type)
    }
}
