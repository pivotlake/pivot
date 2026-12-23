//! Reading a deletion vector blob as a scan's deleted positions.
//!
//! The blob is `[length: u32 BE][magic: D1 D3 39 64][vector][crc: u32 BE]`,
//! where `length` counts the magic and the vector and the CRC-32 covers them
//! both. The vector is a 64-bit roaring bitmap in the portable format, which
//! is the form a scan reads deleted positions in (see
//! [`parquet_engine::DeletionBitmap`]).
//!
//! So a scan reads the vector where the blob's bytes are
//! ([`open_deletion_vector`]) and nothing is decoded. The frame is checked
//! every time the blob is opened. The CRC is computed for bytes that have
//! not passed it, and not again for the very bytes that have (see
//! [`BlobChecksum`]).

use parquet_engine::{BlobChecksum, DeletionBitmap, SegmentedBytes};

const MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
/// How many bytes frame the vector: the length, the magic and the CRC.
const LENGTH_BYTES: usize = 4;
const CRC_BYTES: usize = 4;

/// The positions the deletion vector `blob` deletes from a data file of
/// `row_count` rows, read where the blob's bytes are. The CRC is computed
/// unless `checksum` says these bytes passed it.
pub(crate) fn open_deletion_vector(
    blob: SegmentedBytes,
    row_count: u64,
    checksum: BlobChecksum,
) -> Result<DeletionBitmap, String> {
    let ends_short = |short: usize| format!("it ends {short} bytes short");
    if blob.len() < LENGTH_BYTES {
        return Err(ends_short(LENGTH_BYTES - blob.len()));
    }
    let length = read_u32(&blob, 0) as usize;
    let framed_len = LENGTH_BYTES + length + CRC_BYTES;
    if blob.len() < framed_len {
        return Err(ends_short(framed_len - blob.len()));
    }
    if blob.len() > framed_len {
        return Err(format!(
            "{} bytes follow the CRC of a {length}-byte vector",
            blob.len() - framed_len
        ));
    }
    let body = LENGTH_BYTES..LENGTH_BYTES + length;
    if checksum == BlobChecksum::Unverified {
        let stored_crc = read_u32(&blob, body.end);
        let mut crc = crc32fast::Hasher::new();
        blob.visit_slices(body.clone(), |bytes| crc.update(bytes));
        let computed_crc = crc.finalize();
        if computed_crc != stored_crc {
            return Err(format!(
                "CRC mismatch: computed {computed_crc:#010x}, stored {stored_crc:#010x}"
            ));
        }
    }
    if length < MAGIC.len() {
        return Err(ends_short(MAGIC.len() - length));
    }
    let vector = body.start + MAGIC.len()..body.end;
    if *blob.slice(body.start..vector.start) != MAGIC {
        return Err("the magic bytes are wrong".to_string());
    }
    DeletionBitmap::from_roaring(blob, vector, Some(row_count)).map_err(|error| error.to_string())
}

/// The big-endian number at `offset` of `blob`, which holds its four bytes.
fn read_u32(blob: &SegmentedBytes, offset: usize) -> u32 {
    let bytes = blob.slice(offset..offset + 4);
    u32::from_be_bytes(bytes.as_ref().try_into().expect("four bytes"))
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
        frame(&body)
    }

    /// `body`, the magic and the vector of a blob, with its length and CRC.
    fn frame(body: &[u8]) -> Vec<u8> {
        let mut blob = (body.len() as u32).to_be_bytes().to_vec();
        blob.extend(body);
        blob.extend(crc32fast::hash(body).to_be_bytes());
        blob
    }

    /// The positions `blob` deletes, as a read hands it back when it crosses
    /// pieces of `segment_len` bytes of the cache.
    fn open(blob: &[u8], segment_len: usize, row_count: u64) -> Result<Vec<u64>, String> {
        let segments = blob.chunks(segment_len).map(bytes::Bytes::copy_from_slice);
        let blob = SegmentedBytes::new(segments.collect());
        let deleted = open_deletion_vector(blob, row_count, BlobChecksum::Unverified)?;
        Ok(deleted.list_deleted_in(0..row_count))
    }

    #[test]
    fn opens_array_bitmap_and_run_containers_where_the_blob_is() {
        let mut positions: RoaringTreemap = (0..70_000u64).filter(|p| p % 3 == 0).collect();
        positions.extend([200_000, 200_017, (1 << 32) + 9]);
        positions.insert_range(300_000..300_500);
        positions.optimize();
        let blob = blob_of(&positions);

        let whole = open(&blob, blob.len(), (1 << 32) + 10).unwrap();
        let in_pieces = open(&blob, 4096, (1 << 32) + 10).unwrap();

        assert_eq!(whole, positions.iter().collect::<Vec<_>>());
        assert_eq!(in_pieces, whole);
    }

    #[test]
    fn refuses_a_blob_whose_crc_does_not_match() {
        let mut blob = blob_of(&[3u64, 7].into_iter().collect());
        let last = blob.len() - 1;
        blob[last] ^= 1;

        let error = open(&blob, 5, 10).unwrap_err();

        assert!(error.contains("CRC mismatch"), "{error}");
    }

    #[test]
    fn opens_bytes_that_passed_the_crc_without_computing_it() {
        let mut blob = blob_of(&[3u64, 7].into_iter().collect());
        let last = blob.len() - 1;
        blob[last] ^= 1;
        let blob = SegmentedBytes::new(vec![bytes::Bytes::from(blob)]);

        let deleted = open_deletion_vector(blob, 10, BlobChecksum::Verified).unwrap();

        assert_eq!(deleted.list_deleted_in(0..10), [3, 7]);
    }

    #[test]
    fn refuses_a_position_outside_the_data_file() {
        let blob = blob_of(&[3u64, 12].into_iter().collect());

        let error = open(&blob, blob.len(), 10).unwrap_err();

        assert!(error.contains("position 12"), "{error}");
    }

    #[test]
    fn refuses_a_blob_cut_short_or_run_on() {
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

    #[test]
    fn refuses_a_framed_vector_that_is_no_roaring_bitmap() {
        let mut wrong_magic = vec![0xD1, 0xD3, 0x39, 0x65];
        RoaringTreemap::new()
            .serialize_into(&mut wrong_magic)
            .unwrap();
        let mut cut_vector = MAGIC.to_vec();
        cut_vector.extend(1u64.to_le_bytes());
        let mut unknown_cookie = cut_vector.clone();
        unknown_cookie.extend([0, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF]);

        let wrong_magic = open(&frame(&wrong_magic), 64, 100).unwrap_err();
        let cut_vector = open(&frame(&cut_vector), 64, 100).unwrap_err();
        let unknown_cookie = open(&frame(&unknown_cookie), 64, 100).unwrap_err();
        let no_magic = open(&frame(&[0xD1]), 64, 100).unwrap_err();

        assert!(wrong_magic.contains("magic"), "{wrong_magic}");
        assert!(cut_vector.contains("4 bytes short"), "{cut_vector}");
        assert!(
            unknown_cookie.contains("unknown bitmap cookie"),
            "{unknown_cookie}"
        );
        assert!(no_magic.contains("3 bytes short"), "{no_magic}");
    }
}
