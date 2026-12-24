//! What a table scan reports to a query's live stats: how many files and
//! row groups it had to choose from, and about each row group, whether it
//! read it, found it in memory, or skipped it and why.
//!
//! A stat about one row group has that row group as its value (see
//! [`RowGroupMetadata::describe_for_live_stats`](crate::RowGroupMetadata::describe_for_live_stats)),
//! and is reported once per row group. A stat that counts files or row
//! groups is reported once per scan, with the count as its value.
//!
//! The row groups the statistics rule out never reach a worker: the scan's
//! planning removes them, and reports each as a planning stat. The others
//! are custom stats of the scan's operators. The fetcher reports what it
//! reads and finds in memory, the row-group injectors that feed it report,
//! as the fetcher, what the dynamic filter rules out, and the range cutter
//! reports what a dictionary rules out.

/// How many data files the scanned version of the table holds. A planning
/// stat, reported when the table's metadata counts them.
pub const FILES_IN_TABLE: &str = "files_in_table";

/// How many of the table's files the scan reads: those the pushed-down
/// filters could not rule out by the files' partition or column bounds. A
/// planning stat. A file ruled out this way is never opened, so nothing is
/// reported about its row groups.
pub const FILES_SELECTED: &str = "files_selected";

/// How many row groups the selected files hold. Each of them is then
/// reported once as pruned, read or found in memory, unless the scan was
/// abandoned before it reached the row group. A planning stat.
pub const ROW_GROUPS_IN_SELECTED_FILES: &str = "row_groups_in_selected_files";

/// The fetcher asked for the row group's projected columns, or only for those
/// of its first filter, because the decompressed cache did not hold them all. The value also holds `bytes`,
/// how many it asked for. The compressed cache may serve some of those from
/// memory; the operator's IO counters say what storage was really read.
pub const ROW_GROUP_READ: &str = "row_group_read";

/// Every projected column of the row group was already in memory, so the
/// fetcher read nothing for it.
pub const ROW_GROUP_FROM_MEMORY: &str = "row_group_from_memory";

/// Some rows of the row group passed a pushed-down filter whose columns were
/// read first, so the fetcher asked for more of its columns, for those rows.
/// Reported once per such read, after the row group's one [`ROW_GROUP_READ`] or
/// [`ROW_GROUP_FROM_MEMORY`]. The value also holds `bytes`, as theirs does.
pub const ROW_GROUP_READ_AFTER_FILTER: &str = "row_group_read_after_filter";

/// The statistics in the file's footer proved no row of the row group can
/// match a pushed-down predicate, so the scan was planned without it. A
/// planning stat, not an operator's.
pub const ROW_GROUP_PRUNED_BY_STATISTICS: &str = "row_group_pruned_by_statistics";

/// The scan's dynamic filter (a Top-N's boundary or a join's key bounds)
/// proved no row of the row group can match, when a worker came to claim it.
pub const ROW_GROUP_PRUNED_BY_DYNAMIC_FILTER: &str = "row_group_pruned_by_dynamic_filter";

/// A column's dictionary does not hold a pushed-down equality constant, so
/// the row group's pages were dropped after its read.
pub const ROW_GROUP_PRUNED_BY_DICTIONARY: &str = "row_group_pruned_by_dictionary";
