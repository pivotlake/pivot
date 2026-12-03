//! Fetch stage for Parquet footers.
//!
//! The operator submits logical file ranges through `OperatorIO`; dispatch's
//! requester resolves cache hits, allocates missing compressed-cache extents,
//! and immediately performs the physical reads. This
//! module owns only the footer-specific state machine: read the end of the
//! file, then the footer if it is longer than that, then the offset indexes if
//! the bytes read so far do not hold them.

use super::FileRowGroups;
use crate::thrift::footer::FileMetaData;
use crate::types::columns::TableColumns;
use crate::types::metadata::RowGroupMetadata;
use crate::types::page_locations::FilePageLocations;
use crate::types::table::{
    Error, FOOTER_PROBE_BYTES, Result, parse_footer_thrift, row_groups_from_metadata,
};
use dispatch::io::{FileRange, OpenFile, OperatorIO, ReadRequestId, ReadResponse};
use dispatch::memory::memory_ctx;
use dispatch::{Sender, Unary};
use object_storage::{DataFile, FileRef};
use std::collections::HashMap;
use std::sync::Arc;

const PARQUET_MAGIC: [u8; 4] = *b"PAR1";

/// Local footer reads outstanding before another file is admitted. Footers are
/// small and scattered, so modest concurrency hides per-file latency.
const MAX_DISK_IN_FLIGHT: usize = 32;

/// Parse the 4-byte footer length from a file's `tail` (whose final 8 bytes are
/// `[footer_len][PAR1]`).
pub(super) fn footer_len_from_tail(tail: &[u8]) -> Result<usize> {
    if tail.len() < 8 || tail[tail.len() - 4..] != PARQUET_MAGIC {
        return Err(Error::InvalidFooter("missing PAR1 magic".to_string()));
    }
    let len = &tail[tail.len() - 8..tail.len() - 4];
    Ok(u32::from_le_bytes(len.try_into().unwrap()) as usize)
}

pub(super) struct FileRowGroupsFetcher {
    /// Footer domain state keyed by the node-local logical request id.
    in_flight: HashMap<ReadRequestId, FooterRead>,
    table_columns: TableColumns,
}

impl FileRowGroupsFetcher {
    pub(super) fn new(table_columns: TableColumns) -> Self {
        Self {
            in_flight: HashMap::new(),
            table_columns,
        }
    }

    fn request_region(
        &mut self,
        request: FooterRead,
        range: FileRange,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let id = io.read(
            &memory_ctx().page_caches().compressed,
            request.open_file.clone(),
            [range],
        )?;
        self.in_flight.insert(id, request);
        Ok(())
    }
}

impl Unary<DataFile, FileRowGroups> for FileRowGroupsFetcher {
    fn consume(
        &mut self,
        file: DataFile,
        _sender: &mut dyn Sender<FileRowGroups>,
        io: &mut OperatorIO,
    ) -> dispatch::UnaryResult<()> {
        let DataFile {
            file: file_ref,
            source,
        } = file;
        let size = file_ref.size as usize;
        let open_file = source.open_read(file_ref.size).map_err(crate::op_err)?;
        let request = FooterRead::new(file_ref, open_file, size);
        let range = request.probe_range();
        self.request_region(request, range, io)
    }

    fn ready_for_more_work(&mut self) -> bool {
        let disk_in_flight = self
            .in_flight
            .values()
            .filter(|request| matches!(request.open_file, OpenFile::Local(_)))
            .count();
        let http_in_flight = self.in_flight.len() - disk_in_flight;
        disk_in_flight < MAX_DISK_IN_FLIGHT && http_in_flight < crate::http_readahead()
    }

    fn process_read_response(
        &mut self,
        sender: &mut dyn Sender<FileRowGroups>,
        io: &mut OperatorIO,
        response: ReadResponse,
    ) -> dispatch::UnaryResult<()> {
        let mut request = self
            .in_flight
            .remove(&response.id())
            .expect("response for an unknown footer request");
        let bytes = response.into_bytes();

        match request
            .parse_region(&bytes, &self.table_columns)
            .map_err(crate::op_err)?
        {
            FooterProgress::Read(range) => self.request_region(request, range, io)?,
            FooterProgress::Done(row_groups) => sender.send(FileRowGroups {
                file: request.file,
                row_groups: row_groups.into_iter().map(Arc::new).collect(),
            })?,
        }
        Ok(())
    }

    fn finish(&mut self, _sender: &mut dyn Sender<FileRowGroups>) -> dispatch::UnaryResult<bool> {
        Ok(self.in_flight.is_empty())
    }
}

/// Domain state for one file's footer read. Physical block accounting lives in
/// dispatch; this remembers only how the next completed byte range is parsed.
/// What a footer read is waiting for.
enum AwaitedBytes {
    /// The end of the file. It holds the footer's length and, for most
    /// files, the whole footer and the offset indexes before it.
    FileEnd,
    /// The footer, of a file whose end did not hold all of it.
    Footer,
    /// The offset indexes, which start at `offset` in the file, when the
    /// bytes read for `footer` did not hold them.
    OffsetIndexes { footer: FileMetaData, offset: usize },
}

struct FooterRead {
    file: FileRef,
    open_file: OpenFile,
    size: usize,
    awaited: AwaitedBytes,
}

impl FooterRead {
    fn new(file: FileRef, open_file: OpenFile, size: usize) -> Self {
        Self {
            file,
            open_file,
            size,
            awaited: AwaitedBytes::FileEnd,
        }
    }

    fn probe_range(&self) -> FileRange {
        let probe = self.size.min(FOOTER_PROBE_BYTES);
        FileRange::new(self.size - probe, probe)
    }

    /// Takes the bytes that were awaited. Returns the next range to read,
    /// or the file's row groups once the footer and the offset indexes are
    /// parsed.
    fn parse_region(
        &mut self,
        bytes: &[u8],
        table_columns: &TableColumns,
    ) -> Result<FooterProgress> {
        // The footer, and where in the file `bytes` start.
        let (footer, bytes_offset) =
            match std::mem::replace(&mut self.awaited, AwaitedBytes::FileEnd) {
                AwaitedBytes::FileEnd => {
                    let footer_len = footer_len_from_tail(bytes)?;
                    if footer_len + 8 > self.size {
                        return Err(Error::InvalidFooter(format!(
                            "footer length {footer_len} exceeds file size {}",
                            self.size
                        )));
                    }
                    if footer_len + 8 > bytes.len() {
                        self.awaited = AwaitedBytes::Footer;
                        return Ok(FooterProgress::Read(FileRange::new(
                            self.size - 8 - footer_len,
                            footer_len,
                        )));
                    }
                    let start = bytes.len() - 8 - footer_len;
                    let footer = parse_footer_thrift(&bytes[start..bytes.len() - 8])?;
                    (footer, self.size - bytes.len())
                }
                AwaitedBytes::Footer => (parse_footer_thrift(bytes)?, self.size - 8 - bytes.len()),
                AwaitedBytes::OffsetIndexes { footer, offset } => (footer, offset),
            };

        if let Some(offset_indexes) = FilePageLocations::find_offset_indexes(&footer) {
            if offset_indexes.offset + offset_indexes.len > self.size {
                return Err(Error::InvalidFooter(format!(
                    "an offset index ends at {}, past the file size {}",
                    offset_indexes.offset + offset_indexes.len,
                    self.size
                )));
            }
            let bytes_end = bytes_offset + bytes.len();
            if offset_indexes.offset < bytes_offset
                || offset_indexes.offset + offset_indexes.len > bytes_end
            {
                self.awaited = AwaitedBytes::OffsetIndexes {
                    footer,
                    offset: offset_indexes.offset,
                };
                return Ok(FooterProgress::Read(offset_indexes));
            }
        }
        let page_locations = FilePageLocations::parse(&footer, bytes, bytes_offset)?;
        let row_groups = row_groups_from_metadata(
            footer,
            page_locations,
            self.open_file.clone(),
            table_columns,
        )?;
        Ok(FooterProgress::Done(row_groups))
    }
}

enum FooterProgress {
    /// Read this range of the file next.
    Read(FileRange),
    Done(Vec<RowGroupMetadata>),
}
