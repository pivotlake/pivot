//! Reading a deletion vector blob as a scan's deleted positions.
//!
//! The blob is `[length: u32 BE][magic: D1 D3 39 64][vector][crc: u32 BE]`,
//! where `length` counts the magic and the vector and the CRC-32 covers them
//! both. The vector is a 64-bit roaring bitmap in the portable format: the
//! number of 32-bit bitmaps, then each one after the high 32 bits of its
//! positions, ascending. A 32-bit bitmap is a list of containers of positions
//! sharing their high 16 bits: an array of positions, a bitmap of 65536
//! bits, or a list of runs.
//!
//! A scan of a file whose deleted positions are all in its deletion vector
//! reads the vector where the blob's bytes are
//! ([`open_deletion_vector`]): the frame is checked and nothing is decoded.
//! A file with other deleted positions too has the vector's added to a bit
//! per position with them ([`read_deletion_vector`]): a bitmap container is
//! added as the words it holds, so a dense vector costs a copy rather than a
//! visit per position.

use parquet_engine::{DeletionBitmap, DeletionBitmapBuilder, SegmentedBytes};

const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
/// The cookie of a 32-bit bitmap with run containers; its high 16 bits hold
/// the container count less one.
const COOKIE_WITH_RUNS: u32 = 12347;
/// The cookie of a 32-bit bitmap without run containers.
const COOKIE_WITHOUT_RUNS: u32 = 12346;
/// A bitmap with runs writes container offsets only from this many
/// containers on.
const OFFSETS_FROM_CONTAINERS: usize = 4;
/// A container of more positions than this is a bitmap container.
const ARRAY_CONTAINER_MAX: usize = 4096;
const BITMAP_CONTAINER_BYTES: usize = 8192;

/// The positions the deletion vector `blob` deletes from a data file of
/// `row_count` rows, read where the blob's bytes are.
pub(crate) fn open_deletion_vector(
    blob: SegmentedBytes,
    row_count: u64,
) -> Result<DeletionBitmap, String> {
    let ends_short = |short: usize| format!("it ends {short} bytes short");
    let length = blob
        .read_array(0)
        .ok_or_else(|| ends_short(4 - blob.len()))?;
    let length = u32::from_be_bytes(length) as usize;
    let framed_len = length + 8;
    if blob.len() < framed_len {
        return Err(ends_short(framed_len - blob.len()));
    }
    if blob.len() > framed_len {
        return Err(format!(
            "{} bytes follow the CRC of a {length}-byte vector",
            blob.len() - framed_len
        ));
    }
    let stored_crc = blob.read_array(4 + length).expect("the frame is whole");
    let stored_crc = u32::from_be_bytes(stored_crc);
    let mut crc = crc32fast::Hasher::new();
    blob.visit_slices(4..4 + length, |bytes| crc.update(bytes));
    let computed_crc = crc.finalize();
    if computed_crc != stored_crc {
        return Err(format!(
            "CRC mismatch: computed {computed_crc:#010x}, stored {stored_crc:#010x}"
        ));
    }
    if length < MAGIC.len() {
        return Err(ends_short(MAGIC.len() - length));
    }
    if blob.read_array(4).expect("the frame is whole") != MAGIC {
        return Err("the magic bytes are wrong".to_string());
    }
    DeletionBitmap::from_roaring(blob, 8..4 + length, Some(row_count))
        .map_err(|error| error.to_string())
}

/// Add the positions the deletion vector `blob` deletes to `deleted`.
pub(crate) fn read_deletion_vector(
    blob: &[u8],
    deleted: &DeletionBitmapBuilder,
) -> Result<(), String> {
    let mut reader = Reader { bytes: blob };
    let length = u32::from_be_bytes(reader.take_array()?) as usize;
    let body = reader.take(length)?;
    let stored_crc = u32::from_be_bytes(reader.take_array()?);
    if !reader.bytes.is_empty() {
        return Err(format!(
            "{} bytes follow the CRC of a {length}-byte vector",
            reader.bytes.len()
        ));
    }
    let computed_crc = crc32fast::hash(body);
    if computed_crc != stored_crc {
        return Err(format!(
            "CRC mismatch: computed {computed_crc:#010x}, stored {stored_crc:#010x}"
        ));
    }
    let mut body = Reader { bytes: body };
    if body.take_array::<4>()? != MAGIC {
        return Err("the magic bytes are wrong".to_string());
    }
    let bitmap_count = u64::from_le_bytes(body.take_array()?);
    let mut last_key = None;
    for _ in 0..bitmap_count {
        let key = u32::from_le_bytes(body.take_array()?);
        if last_key.is_some_and(|last| key <= last) {
            return Err(format!("bitmap key {key} does not ascend"));
        }
        last_key = Some(key);
        read_bitmap(&mut body, (key as u64) << 32, deleted)?;
    }
    if !body.bytes.is_empty() {
        return Err(format!("{} bytes follow the last bitmap", body.bytes.len()));
    }
    Ok(())
}

/// Read one 32-bit bitmap of positions `high` on, adding them to `deleted`.
fn read_bitmap(
    reader: &mut Reader,
    high: u64,
    deleted: &DeletionBitmapBuilder,
) -> Result<(), String> {
    let cookie = u32::from_le_bytes(reader.take_array()?);
    let (container_count, run_flags) = if cookie & 0xFFFF == COOKIE_WITH_RUNS {
        let container_count = (cookie >> 16) as usize + 1;
        let run_flags = reader.take(container_count.div_ceil(8))?;
        (container_count, Some(run_flags))
    } else if cookie == COOKIE_WITHOUT_RUNS {
        let container_count = u32::from_le_bytes(reader.take_array()?) as usize;
        (container_count, None)
    } else {
        return Err(format!("unknown bitmap cookie {cookie:#x}"));
    };
    let headers = reader.take(container_count * 4)?;
    if run_flags.is_none() || container_count >= OFFSETS_FROM_CONTAINERS {
        reader.take(container_count * 4)?;
    }
    let mut last_key = None;
    for (index, header) in headers.as_chunks::<4>().0.iter().enumerate() {
        let key = u16::from_le_bytes([header[0], header[1]]);
        if last_key.is_some_and(|last| key <= last) {
            return Err(format!("container key {key} does not ascend"));
        }
        last_key = Some(key);
        let cardinality = u16::from_le_bytes([header[2], header[3]]) as usize + 1;
        let base = high | (key as u64) << 16;
        let is_run = run_flags.is_some_and(|flags| flags[index / 8] >> (index % 8) & 1 == 1);
        let outside = |error: parquet_engine::PositionOutsideFile| error.to_string();
        if is_run {
            let run_count = u16::from_le_bytes(reader.take_array()?) as usize;
            for run in reader.take(run_count * 4)?.as_chunks::<4>().0 {
                let start = base + u16::from_le_bytes([run[0], run[1]]) as u64;
                let length = u16::from_le_bytes([run[2], run[3]]) as u64 + 1;
                deleted.add_range(start..start + length).map_err(outside)?;
            }
        } else if cardinality <= ARRAY_CONTAINER_MAX {
            let values = reader.take(cardinality * 2)?;
            let positions = values
                .as_chunks::<2>()
                .0
                .iter()
                .map(|value| base + u16::from_le_bytes(*value) as u64);
            deleted
                .add_ascending_positions(positions)
                .map_err(outside)?;
        } else {
            let words = reader.take(BITMAP_CONTAINER_BYTES)?;
            deleted
                .add_words((base / 64) as usize, words)
                .map_err(outside)?;
        }
    }
    Ok(())
}

/// The bytes of a blob still to be read.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        if len > self.bytes.len() {
            return Err(format!("it ends {} bytes short", len - self.bytes.len()));
        }
        let (taken, rest) = self.bytes.split_at(len);
        self.bytes = rest;
        Ok(taken)
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        Ok(self.take(N)?.try_into().expect("N bytes"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roaring::RoaringTreemap;

    /// The blob of a deletion vector of `positions`, framed as Iceberg
    /// frames it.
    fn blob_of(positions: &RoaringTreemap) -> Vec<u8> {
        let mut body = MAGIC.to_vec();
        positions.serialize_into(&mut body).unwrap();
        let mut blob = (body.len() as u32).to_be_bytes().to_vec();
        blob.extend(&body);
        blob.extend(crc32fast::hash(&body).to_be_bytes());
        blob
    }

    /// `blob` as a read hands it back when it crosses pieces of
    /// `segment_len` bytes of the cache.
    fn open(blob: &[u8], segment_len: usize, row_count: u64) -> Result<Vec<u64>, String> {
        let segments = blob.chunks(segment_len).map(bytes::Bytes::copy_from_slice);
        let blob = SegmentedBytes::new(segments.collect());
        let deleted = open_deletion_vector(blob, row_count)?;
        Ok(deleted.deleted_positions_in(0..row_count).collect())
    }

    fn read(blob: &[u8], row_count: u64) -> Result<Vec<u64>, String> {
        let deleted = DeletionBitmapBuilder::new(row_count);
        read_deletion_vector(blob, &deleted)?;
        Ok(deleted
            .finish()
            .deleted_positions_in(0..row_count)
            .collect())
    }

    #[test]
    fn reads_array_bitmap_and_run_containers() {
        let mut positions: RoaringTreemap = (0..70_000u64).filter(|p| p % 3 == 0).collect();
        positions.extend([200_000, 200_017]);
        positions.insert_range(300_000..300_500);
        positions.optimize();

        let read = read(&blob_of(&positions), 400_000).unwrap();

        assert_eq!(read, positions.iter().collect::<Vec<_>>());
    }

    #[test]
    fn refuses_a_blob_whose_crc_does_not_match() {
        let mut blob = blob_of(&[3u64, 7].into_iter().collect());
        let last = blob.len() - 1;
        blob[last] ^= 1;

        let error = read(&blob, 10).unwrap_err();

        assert!(error.contains("CRC mismatch"), "{error}");
    }

    #[test]
    fn refuses_a_position_outside_the_data_file() {
        let blob = blob_of(&[3u64, 12].into_iter().collect());

        let error = read(&blob, 10).unwrap_err();

        assert!(error.contains("position 12"), "{error}");
    }

    #[test]
    fn opens_array_bitmap_and_run_containers_where_the_blob_is() {
        let mut positions: RoaringTreemap = (0..70_000u64).filter(|p| p % 3 == 0).collect();
        positions.extend([200_000, 200_017]);
        positions.insert_range(300_000..300_500);
        positions.optimize();
        let blob = blob_of(&positions);

        let whole = open(&blob, blob.len(), 400_000).unwrap();
        let in_pieces = open(&blob, 4096, 400_000).unwrap();

        assert_eq!(whole, positions.iter().collect::<Vec<_>>());
        assert_eq!(in_pieces, whole);
    }

    #[test]
    fn opening_refuses_a_blob_whose_crc_does_not_match() {
        let mut blob = blob_of(&[3u64, 7].into_iter().collect());
        let last = blob.len() - 1;
        blob[last] ^= 1;

        let error = open(&blob, 5, 10).unwrap_err();

        assert!(error.contains("CRC mismatch"), "{error}");
    }

    #[test]
    fn opening_refuses_a_position_outside_the_data_file() {
        let blob = blob_of(&[3u64, 12].into_iter().collect());

        let error = open(&blob, blob.len(), 10).unwrap_err();

        assert!(error.contains("position 12"), "{error}");
    }

    #[test]
    fn opening_refuses_a_blob_cut_short_or_run_on() {
        let blob = blob_of(&[3u64, 12].into_iter().collect());
        let mut longer = blob.clone();
        longer.push(0);

        let short = open(&blob[..blob.len() - 3], 64, 100).unwrap_err();
        let long = open(&longer, 64, 100).unwrap_err();
        let empty = open(&[], 64, 100).unwrap_err();

        assert!(short.contains("3 bytes short"), "{short}");
        assert!(long.contains("1 bytes follow"), "{long}");
        assert!(empty.contains("4 bytes short"), "{empty}");
    }
}
