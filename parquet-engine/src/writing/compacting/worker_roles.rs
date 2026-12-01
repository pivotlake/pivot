//! Which worker does which part of a compaction.
//!
//! Most of a compaction's work can be done by any worker. Three parts
//! cannot, because other work waits for them or because they take long:
//!
//! - The *compaction worker* runs the compacter, and the gate and the
//!   cutter that it tells what to let through. Every row the output takes
//!   passes through it, so it takes no work that keeps it busy for long:
//!   it decompresses, decodes, gathers and encodes nothing.
//! - The *write worker* joins the pieces of the output's row groups and
//!   puts them in file order. It gathers and encodes nothing.
//! - The *decode workers* decode the rows the cutter cuts. Every range of
//!   a read goes to the same one, which decodes the read as one stream:
//!   another worker would have to skip into the page from its start, and
//!   when many files are merged a range is a small part of a page. A range
//!   the output waits for must not wait behind a long turn, so a decode
//!   worker encodes nothing: encoding a leaf of a row group is the one
//!   part that takes long.
//!
//! Every worker that is none of these encodes leaves. Gathering is done by
//! every worker but the compaction worker and the write worker.
//!
//! With few workers the parts share them: a single worker does everything,
//! and with two the second does everything the compaction worker does not.

/// Of the workers that are neither the compaction worker nor the write
/// worker, one in this many is a decode worker. Decompressing and decoding
/// take about a tenth of a compaction's work, and a decode worker also
/// gathers.
const WORKERS_PER_DECODE_WORKER: usize = 4;

/// The workers of a compaction and the parts they take.
pub(crate) struct WorkerRoles {
    pub(crate) worker_count: usize,
    pub(crate) compaction_worker: usize,
    pub(crate) write_worker: usize,
    /// The workers that decode, each the ranges of its share of the reads.
    decode_workers: Vec<usize>,
}

impl WorkerRoles {
    /// The parts of a compaction among `worker_count` workers, of which
    /// `compaction_worker` runs the compacter. The write worker is the
    /// next worker after it.
    pub(crate) fn new(worker_count: usize, compaction_worker: usize) -> Self {
        let write_worker = (compaction_worker + 1) % worker_count;
        let other_workers: Vec<usize> = (0..worker_count)
            .filter(|&worker| worker != compaction_worker && worker != write_worker)
            .collect();
        let decode_worker_count = (other_workers.len() / WORKERS_PER_DECODE_WORKER).max(1);
        let decode_workers = match other_workers.is_empty() {
            true => vec![write_worker],
            false => other_workers[..decode_worker_count].to_vec(),
        };
        Self {
            worker_count,
            compaction_worker,
            write_worker,
            decode_workers,
        }
    }

    /// The worker that decodes the ranges of the read numbered `read`.
    pub(crate) fn find_decode_worker_of(&self, read: usize) -> usize {
        self.decode_workers[read % self.decode_workers.len()]
    }

    /// For each worker, whether it decompresses pages: every worker but
    /// the compaction worker, unless it is the only one.
    pub(crate) fn list_workers_that_decompress(&self) -> Vec<bool> {
        (0..self.worker_count)
            .map(|worker| worker != self.compaction_worker || self.worker_count == 1)
            .collect()
    }

    /// For each worker, whether it gathers the rows of merged batches into
    /// output order: every worker but the compaction worker and the write
    /// worker, while there is a third. With two workers the write worker
    /// gathers, and a single worker does everything.
    pub(crate) fn list_workers_that_gather(&self) -> Vec<bool> {
        (0..self.worker_count)
            .map(|worker| match self.worker_count {
                1 => true,
                2 => worker != self.compaction_worker,
                _ => worker != self.compaction_worker && worker != self.write_worker,
            })
            .collect()
    }

    /// For each worker, whether it encodes leaves: the workers that gather
    /// and do not decode. When every worker that gathers also decodes,
    /// they all encode.
    pub(crate) fn list_workers_that_encode(&self) -> Vec<bool> {
        let gathers = self.list_workers_that_gather();
        let encodes: Vec<bool> = (0..self.worker_count)
            .map(|worker| gathers[worker] && !self.decode_workers.contains(&worker))
            .collect();
        match encodes.contains(&true) {
            true => encodes,
            false => gathers,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_single_worker_takes_every_part() {
        let roles = WorkerRoles::new(1, 0);

        let parts = (
            roles.find_decode_worker_of(7),
            roles.list_workers_that_decompress(),
            roles.list_workers_that_gather(),
            roles.list_workers_that_encode(),
        );

        assert_eq!(parts, (0, vec![true], vec![true], vec![true]));
    }

    #[test]
    fn the_second_of_two_workers_takes_what_the_compaction_worker_does_not() {
        let roles = WorkerRoles::new(2, 1);

        let parts = (
            roles.write_worker,
            roles.find_decode_worker_of(7),
            roles.list_workers_that_gather(),
            roles.list_workers_that_encode(),
        );

        assert_eq!(parts, (0, 0, vec![true, false], vec![true, false]));
    }

    #[test]
    fn a_decode_worker_encodes_nothing_while_another_worker_can() {
        let roles = WorkerRoles::new(10, 0);

        let decode_workers: Vec<usize> = (0..4)
            .map(|read| roles.find_decode_worker_of(read))
            .collect();
        let encodes = roles.list_workers_that_encode();

        assert_eq!(decode_workers, [2, 3, 2, 3]);
        assert_eq!(
            encodes,
            [
                false, false, false, false, true, true, true, true, true, true
            ]
        );
    }

    #[test]
    fn the_only_worker_that_gathers_also_decodes_and_encodes() {
        let roles = WorkerRoles::new(3, 0);

        let parts = (
            roles.find_decode_worker_of(0),
            roles.list_workers_that_encode(),
        );

        assert_eq!(parts, (2, vec![false, false, true]));
    }
}
