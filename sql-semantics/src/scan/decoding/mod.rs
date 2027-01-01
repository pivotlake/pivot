//! Reads the bytes of Parquet pages, for an operator that decodes them itself.
//!
//! All of this is proved against `page_encoding` and `variant_encoding`, so an operator can also do
//! without it, and read the bytes in its own way.
//!
//! - `split_bytes` reads a page that is split over several buffers, `pieces` finds those of its
//!   bytes that are in one, and `joined_buffers` puts it together.
//! - `page_parts` splits a page into the levels and the values.
//! - `runs` goes through the runs that levels and positions in a dictionary are stored in, and
//!   `split_runs` does so for a page that is split.
//! - `marks` reads the levels as a bit for each row, and `one_bit_levels` those that are 0 or 1.
//!   `marked_values` moves the values of a page to the rows that have one.
//! - `packed_numbers` reads the numbers of a run, and `varints` those with a length of their own.
//!   `constant_width` has the instructions that read eight of them at once.
//!   `number_groups` is for the numbers of very short runs, and `number_sums` for those of which
//!   only the sum is needed.
//! - `value_tables` finds the values of a dictionary for many positions at once.
//! - `differences` reads numbers that are stored as the differences between them.
//! - `texts` finds the texts of a page, `text_lengths` reads their lengths if the page has these
//!   first, and `picked_texts` then finds the texts of selected rows.
//! - `signed_numbers` reads decimals.
//! - `variants` reads the values of variants, and finds a field without reading the others.

pub mod constant_width;
pub mod differences;
pub mod joined_buffers;
pub mod marked_values;
pub mod marks;
pub mod number_groups;
pub mod number_sums;
pub mod one_bit_levels;
pub mod packed_numbers;
pub mod page_parts;
pub mod picked_texts;
pub mod pieces;
pub mod runs;
pub mod signed_numbers;
pub mod split_bytes;
pub mod split_runs;
pub mod text_lengths;
pub mod texts;
pub mod value_tables;
pub mod variants;
pub mod varints;
