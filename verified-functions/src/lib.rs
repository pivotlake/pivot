//! Functions that a user declares with SQL, and that run other code which is proved to return
//! the rows of that SQL.
//!
//! ```sql
//! CREATE FUNCTION find_teams(service BIGINT)
//!     FOR $$ SELECT ... WHERE requests.service = ? $$
//!     LANGUAGE verus FROM STDIN;
//! SELECT * FROM find_teams(5);
//! ```

mod definition;
mod library;
mod source;
mod statement;
mod tools;
mod verified_function;

pub use definition::{DefinitionError, FunctionDefinition};
pub use source::{FunctionSource, MAX_ARCHIVE_BYTES, SourceError};
pub use statement::{Argument, FunctionDeclaration, FunctionStatement, SyntaxError};
pub use tools::{CreationError, FunctionTools, ToolsError};
pub use verified_function::VerifiedFunction;
