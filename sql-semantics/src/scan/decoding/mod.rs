//! Reads the bytes of Parquet pages, for an operator that decodes them itself.
//!
//! All of this is proved against `page_encoding` and `variant_encoding`, so an operator can also do
//! without it, and read the bytes in its own way.
//!
//! - `joined_buffers` puts a page together that is split over several buffers.
//! - `page_parts` splits a page into the levels and the values.
//! - `runs` goes through the runs that levels and positions in a dictionary are stored in.
//! - `packed_numbers` reads any number out of a run, and `varints` those with a length of their own.
//! - `differences` reads numbers that are stored as the differences between them.
//! - `texts` finds the texts of a page, and `signed_numbers` reads decimals.
//! - `variants` reads the values of variants, and finds a field without reading the others.

pub mod differences;
pub mod joined_buffers;
pub mod packed_numbers;
pub mod page_parts;
pub mod runs;
pub mod signed_numbers;
pub mod texts;
pub mod variants;
pub mod varints;
