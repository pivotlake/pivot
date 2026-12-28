//! The functions that users have created.

use planner::TableFunction;
use planner::catalog::{Error, Result};
use std::collections::HashMap;
use std::sync::Arc;

/// A function that a user has created.
#[derive(Clone)]
pub enum UserFunction {
    Ready(Arc<dyn TableFunction>),
    /// It cannot be called, for this reason.
    Unavailable(String),
}

/// The functions that users have created, by their names in lower case. A transaction keeps
/// the ones that there were when it began.
#[derive(Clone, Default)]
pub(crate) struct UserFunctions {
    by_name: Arc<HashMap<String, UserFunction>>,
}

impl UserFunctions {
    pub(crate) fn has(&self, name: &str) -> bool {
        self.by_name.contains_key(&name.to_ascii_lowercase())
    }

    pub(crate) fn find(&self, name: &str) -> Result<Option<Arc<dyn TableFunction>>> {
        match self.by_name.get(&name.to_ascii_lowercase()) {
            Some(UserFunction::Ready(function)) => Ok(Some(function.clone())),
            Some(UserFunction::Unavailable(reason)) => Err(Error::Other(
                format!("the function `{name}` cannot be called: {reason}").into(),
            )),
            None => Ok(None),
        }
    }

    pub(crate) fn insert(&mut self, name: &str, function: UserFunction) {
        Arc::make_mut(&mut self.by_name).insert(name.to_ascii_lowercase(), function);
    }

    pub(crate) fn remove(&mut self, name: &str) {
        Arc::make_mut(&mut self.by_name).remove(&name.to_ascii_lowercase());
    }
}

impl std::fmt::Debug for UserFunctions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.by_name.keys()).finish()
    }
}
