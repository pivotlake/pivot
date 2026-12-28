//! Loads the compiled code of a function into the server.

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};
use sql_semantics::proved_plan::CreateChain;
use std::path::Path;

/// Loads the library at `path`, whose `lib.rs` pivot wrote, and which was compiled for this
/// build of pivot.
pub(crate) fn load_create_chain(path: &Path) -> Result<CreateChain, libloading::Error> {
    // SAFETY: the library has no code that runs while it is loaded, and `CREATE_CHAIN` has
    // the type that the `lib.rs` gives it.
    unsafe {
        let library = Library::open(Some(path), RTLD_NOW | RTLD_LOCAL)?;
        let create_chain = **library.get::<*const CreateChain>(b"CREATE_CHAIN")?;
        // The library stays loaded until the server ends, because a query can still run its
        // code after the function was dropped.
        std::mem::forget(library);
        Ok(create_chain)
    }
}
