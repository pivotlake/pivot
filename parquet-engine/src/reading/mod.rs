//! - [`fetching_filter`] — a scan that applies a filter's conditions itself.
//!   Its `FetchingFilter` runs after the decoders. It checks the conditions,
//!   then has the fetcher read the remaining columns only for the rows that
//!   pass.

mod fetching;
pub use fetching::{InMemoryInjectorFactory, RowGroupFetcherFactory};

pub(crate) mod deleted_positions;

mod indexer;
pub use indexer::IndexerFactory;

mod decompressor;
pub use decompressor::{DecompressorFactory, Error as DecompressorError};

pub(crate) mod decoding;
pub use decoding::{ColumnDecoderError, DecoderFactory, ScanEqualityPredicate, WorkerAllocator};

mod range_cutter;
pub use range_cutter::{DecodeRange, RangeCutterFactory};

pub(crate) mod fetching_filter;

mod materializer;
pub use materializer::MaterializerFactory;

pub(crate) mod record_batch_metadata;

pub mod scan_live_stats;

mod empty_projection_scan;

mod scan;
pub(crate) use scan::compaction_scan;
pub use scan::{materialize, table_input_with_filter_and_eq_predicates};
