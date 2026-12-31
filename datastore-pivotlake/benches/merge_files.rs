//! What one compaction of many files with overlapping sort keys costs in time
//! and in memory at its peak.
//!
//! Every input file covers the whole range of the sort key, so each output row
//! group takes rows from all of them. The inputs are written once, under the
//! store given, and used again by later runs. They come in two shapes:
//!
//! - `dictionaries`: many string columns of few enough distinct values that
//!   the output is dictionary-encoded. Each output row group then has a column
//!   chunk of about a dictionary page per column, none of which can leave
//!   before the ones ahead of it, so the most encoded bytes wait in memory.
//! - `logs`: a few columns as a service's logs have them, mostly made up of a
//!   text column whose values do not repeat.
//!
//! Each repeat runs on a worker pool of its own, whose caches start empty, and
//! prints:
//!
//! - `seconds`: how long the compaction took, with the input footers read.
//! - `peak ring`: the most memory operators held of the ring, sampled every
//!   few milliseconds. What the caches hold is left out: it is given back
//!   whenever an operator asks for memory.
//! - `peak total`: the most of that and the heap together at one moment.
//!
//! The peak changes from run to run, so compare several repeats.
//!
//! # Running
//!
//! ```sh
//! cargo bench -p datastore-pivotlake --bench merge_files -- \
//!     --store <a directory or s3://bucket/prefix> \
//!     --spill-directory <a directory on a local disk>
//! ```
//!
//! Arguments: `--store` (required), `--spill-directory` (none by default, and
//! then nothing is spilled), `--input` (`dictionaries` by default, or `logs`),
//! `--files` (default 50), `--rows-per-file` (default 131072), `--columns`
//! (the string columns of `dictionaries`, default 200), `--waiting-mib` (the
//! encoded MiB that may wait in memory before they are spilled, default 1024),
//! `--memory-mib` (the size of the ring, default 12288), `--workers` (default
//! all cores), `--repeats` (default 3).

use std::ffi::{CStr, c_void};
use std::path::PathBuf;
use std::ptr::null_mut;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
use dispatch::memory::{Clock, Ring, SlotUsage, memory_ctx};
use dispatch::{Dispatch, SpillDirectory, block_size_bytes};
use object_storage::{
    FileRef, INSTANCE_METADATA_ENDPOINT, ObjectPath, ObjectStore, look_up_instance_bandwidth,
    open_store,
};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet_engine::writing::ROW_GROUP_ROWS;
use parquet_engine::writing::compactions::{CompactionSize, InputOrder, compact_to_object_store};
use parquet_engine::{ParquetTable, TableColumns};
use tikv_jemalloc_sys::mallctl;

const MIB: usize = 1024 * 1024;

/// The column the inputs are sorted by.
const SORT_COLUMN: &str = "key";

/// Compressed bytes an output file is cut at.
const TARGET_FILE_BYTES: usize = 1024 * MIB;

/// The distinct values of each column of `dictionaries`: as many 36-byte
/// strings as one dictionary page has room for.
const DISTINCT_VALUES: usize = 25_000;

/// Rows handed to the Parquet writer at once.
const ROWS_PER_BATCH: usize = 64 * 1024;

/// Input files written at the same time.
const FILES_WRITTEN_AT_ONCE: usize = 8;

const TIME_BETWEEN_SAMPLES: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, PartialEq)]
enum InputShape {
    Dictionaries,
    Logs,
}

struct Arguments {
    store: String,
    spill_directory: Option<PathBuf>,
    input: InputShape,
    files: usize,
    rows_per_file: usize,
    columns: usize,
    waiting_mib: usize,
    memory_mib: usize,
    workers: usize,
    repeats: usize,
}

impl Arguments {
    fn parse() -> Self {
        let mut arguments = Self {
            store: String::new(),
            spill_directory: None,
            input: InputShape::Dictionaries,
            files: 50,
            rows_per_file: ROW_GROUP_ROWS,
            columns: 200,
            waiting_mib: 1024,
            memory_mib: 12 * 1024,
            workers: core_affinity::get_core_ids().unwrap().len(),
            repeats: 3,
        };
        let mut given = std::env::args().skip(1);
        while let Some(name) = given.next() {
            // Cargo passes `--bench` to every bench binary.
            if name == "--bench" {
                continue;
            }
            let value = given
                .next()
                .unwrap_or_else(|| panic!("{name} takes a value"));
            let read_count = || -> usize {
                value
                    .parse()
                    .unwrap_or_else(|_| panic!("{name} takes a whole number, not `{value}`"))
            };
            match name.as_str() {
                "--store" => arguments.store = value,
                "--spill-directory" => arguments.spill_directory = Some(PathBuf::from(&value)),
                "--input" => {
                    arguments.input = match value.as_str() {
                        "dictionaries" => InputShape::Dictionaries,
                        "logs" => InputShape::Logs,
                        _ => panic!("--input is `dictionaries` or `logs`, not `{value}`"),
                    }
                }
                "--files" => arguments.files = read_count(),
                "--rows-per-file" => arguments.rows_per_file = read_count(),
                "--columns" => arguments.columns = read_count(),
                "--waiting-mib" => arguments.waiting_mib = read_count(),
                "--memory-mib" => arguments.memory_mib = read_count(),
                "--workers" => arguments.workers = read_count(),
                "--repeats" => arguments.repeats = read_count(),
                _ => panic!("unknown argument {name}"),
            }
        }
        assert!(
            !arguments.store.is_empty(),
            "--store names where the files are written"
        );
        assert!(arguments.repeats >= 1, "--repeats is at least 1");
        arguments
    }

    /// The directory the inputs are kept in, named for all that decides what
    /// is in them.
    fn name_input_directory(&self) -> ObjectPath {
        let shape = match self.input {
            InputShape::Dictionaries => format!("dictionaries-{}", self.columns),
            InputShape::Logs => "logs".to_string(),
        };
        ObjectPath::new(format!(
            "input-{shape}-{}x{}",
            self.files, self.rows_per_file
        ))
    }
}

/// Deterministic splitmix64, so every run is over the same values.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, limit: usize) -> usize {
        (self.next() % limit as u64) as usize
    }
}

/// Makes the rows of the input files.
struct InputRows<'a> {
    arguments: &'a Arguments,
    /// The distinct values of each column of `dictionaries`, which all files
    /// share.
    dictionaries: Vec<ArrayRef>,
}

impl<'a> InputRows<'a> {
    fn new(arguments: &'a Arguments) -> Self {
        let columns = match arguments.input {
            InputShape::Dictionaries => arguments.columns,
            InputShape::Logs => 0,
        };
        let dictionaries = (0..columns)
            .map(|column| {
                let mut random = Random(column as u64);
                let values = (0..DISTINCT_VALUES).map(|_| {
                    let (high, low) = (random.next(), random.next());
                    format!("{high:016x}-{low:016x}-{:02x}", column % 256)
                });
                Arc::new(StringArray::from_iter_values(values)) as ArrayRef
            })
            .collect();
        Self {
            arguments,
            dictionaries,
        }
    }

    /// Rows `first_row..first_row + rows` of file number `file`. The files
    /// take turns on the values of the sort column.
    fn build_batch(&self, file: usize, first_row: usize, rows: usize) -> RecordBatch {
        let mut random = Random(((file as u64) << 40) | first_row as u64 | (1 << 63));
        let keys = (first_row..first_row + rows)
            .map(|row| (row * self.arguments.files + file) as i64)
            .collect::<Int64Array>();
        let mut columns: Vec<(String, ArrayRef)> = vec![(SORT_COLUMN.into(), Arc::new(keys))];
        match self.arguments.input {
            InputShape::Dictionaries => {
                for (column, dictionary) in self.dictionaries.iter().enumerate() {
                    let ids = (0..rows)
                        .map(|_| random.below(DISTINCT_VALUES) as i32)
                        .collect::<Int32Array>();
                    let values = DictionaryArray::<Int32Type>::new(ids, dictionary.clone());
                    columns.push((format!("c{column}"), Arc::new(values)));
                }
            }
            InputShape::Logs => {
                let mut push = |name: &str, values: Vec<String>| {
                    columns.push((name.into(), Arc::new(StringArray::from(values))));
                };
                push(
                    "service",
                    (0..rows)
                        .map(|_| format!("service-{}", random.below(40)))
                        .collect(),
                );
                push(
                    "level",
                    (0..rows)
                        .map(|_| ["INFO", "INFO", "INFO", "WARN", "ERROR"][random.below(5)].into())
                        .collect(),
                );
                push(
                    "body",
                    (0..rows)
                        .map(|_| {
                            format!(
                                "request {:016x} for /api/v1/accounts/{}/orders/{} answered \
                                 with status {} after {} us, {} bytes sent to 10.{}.{}.{}",
                                random.next(),
                                random.below(1_000_000),
                                random.below(10_000_000),
                                [200, 201, 404, 500][random.below(4)],
                                random.below(900_000),
                                random.below(60_000),
                                random.below(256),
                                random.below(256),
                                random.below(256),
                            )
                        })
                        .collect(),
                );
            }
        }
        RecordBatch::try_from_iter(columns).unwrap()
    }

    fn encode_file(&self, file: usize) -> Vec<u8> {
        let rows = self.arguments.rows_per_file;
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        // The columns are plain strings to whoever reads the file, however
        // they were handed to the writer.
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true);
        let schema = self.build_batch(file, 0, 1).schema();
        let mut writer = ArrowWriter::try_new_with_options(Vec::new(), schema, options).unwrap();
        for first_row in (0..rows).step_by(ROWS_PER_BATCH) {
            let batch_rows = ROWS_PER_BATCH.min(rows - first_row);
            writer
                .write(&self.build_batch(file, first_row, batch_rows))
                .unwrap();
        }
        writer.into_inner().unwrap()
    }
}

/// The input files under `directory`, with those that are not there yet
/// written first.
fn prepare_inputs(
    arguments: &Arguments,
    store: &dyn ObjectStore,
    directory: &ObjectPath,
) -> Vec<FileRef> {
    let paths: Vec<ObjectPath> = (0..arguments.files)
        .map(|file| ObjectPath::new(format!("{file:05}.parquet")))
        .collect();
    let missing: Vec<usize> = (0..arguments.files)
        .filter(|&file| {
            let key = directory.resolve(&paths[file]);
            store.object_size(&key).unwrap().is_none()
        })
        .collect();
    if !missing.is_empty() {
        println!("writing {} input files", missing.len());
        let rows = InputRows::new(arguments);
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..FILES_WRITTEN_AT_ONCE {
                scope.spawn(|| {
                    while let Some(&file) = missing.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let key = directory.resolve(&paths[file]);
                        store.put(&key, &rows.encode_file(file)).unwrap();
                    }
                });
            }
        });
    }
    paths
        .into_iter()
        .map(|path| FileRef {
            size: store
                .object_size(&directory.resolve(&path))
                .unwrap()
                .expect("the input file was written"),
            path,
        })
        .collect()
}

/// The bytes the process has allocated and not freed, as its allocator counts
/// them now.
fn read_heap_bytes() -> usize {
    let call = |name: &CStr, old: *mut c_void, old_length: *mut usize, new: *mut c_void, length| {
        let status = unsafe { mallctl(name.as_ptr(), old, old_length, new, length) };
        assert_eq!(status, 0, "the allocator answers {name:?}");
    };
    let mut epoch: u64 = 1;
    call(
        c"epoch",
        null_mut(),
        null_mut(),
        (&raw mut epoch).cast(),
        size_of::<u64>(),
    );
    let mut allocated: usize = 0;
    let mut length = size_of::<usize>();
    call(
        c"stats.allocated",
        (&raw mut allocated).cast(),
        &raw mut length,
        null_mut(),
        0,
    );
    allocated
}

/// Let remote reads use the network card of the cloud instance the process
/// runs on, as a server does when it starts.
fn limit_remote_reads_to_network_bandwidth() {
    let bits_per_second = match look_up_instance_bandwidth(INSTANCE_METADATA_ENDPOINT) {
        Ok(bandwidth) => bandwidth.baseline_bits_per_second,
        Err(error) => {
            println!("network bandwidth unknown, so remote reads are held to a low rate: {error}");
            dispatch::ASSUMED_NETWORK_BITS_PER_SECOND
        }
    };
    dispatch::limit_network_receive_rate(bits_per_second);
}

#[derive(Default)]
struct PeakMemory {
    ring_bytes: usize,
    total_bytes: usize,
}

impl PeakMemory {
    /// Sample until `is_finished`.
    fn watch(ring: &Ring, clock: &Clock, is_finished: &AtomicBool) -> Self {
        let mut peak = Self::default();
        while !is_finished.load(Ordering::Relaxed) {
            let held_blocks = (0..ring.len())
                .filter(|&slot| {
                    clock.owner(slot).is_none() && !matches!(ring.slot_usage(slot), SlotUsage::Idle)
                })
                .count();
            let ring_bytes = held_blocks * block_size_bytes();
            peak.ring_bytes = peak.ring_bytes.max(ring_bytes);
            peak.total_bytes = peak.total_bytes.max(ring_bytes + read_heap_bytes());
            std::thread::sleep(TIME_BETWEEN_SAMPLES);
        }
        peak
    }
}

/// Compact `inputs` once on a new worker pool, and delete what it wrote.
fn measure_compaction(
    arguments: &Arguments,
    store: &Arc<dyn ObjectStore>,
    input_directory: &ObjectPath,
    inputs: &[FileRef],
) -> (Duration, PeakMemory) {
    let spill_directory = arguments
        .spill_directory
        .as_ref()
        .map(|path| SpillDirectory::open(path).unwrap());
    let pool = Dispatch::spin_up_with_spill_directory(
        arguments.workers,
        arguments.memory_mib * MIB / block_size_bytes(),
        None,
        spill_directory,
    );
    let dispatcher = pool.dispatcher();
    // Workers own these for as long as the pool is up, and the thread that
    // samples them ends before that.
    let (ring, clock) = dispatcher
        .run_on_worker(|| (memory_ctx().ring(), memory_ctx().clock()))
        .unwrap();
    let output_directory = ObjectPath::new(format!("output-{}", uuid::Uuid::new_v4()));
    // A local store writes into a directory that is there.
    let local_output = store
        .local_root()
        .map(|root| root.join(output_directory.as_str()));
    if let Some(path) = &local_output {
        std::fs::create_dir(path).unwrap();
    }
    let is_finished = AtomicBool::new(false);

    let (taken, peak) = std::thread::scope(|scope| {
        let watcher = scope.spawn(|| PeakMemory::watch(ring, clock, &is_finished));
        let started = Instant::now();
        let locations = inputs
            .iter()
            .map(|input| {
                input
                    .clone()
                    .into_data_file(store.as_ref(), input_directory)
                    .unwrap()
            })
            .collect();
        let table = ParquetTable::from_locations(dispatcher, locations, &[]).map(Arc::new);
        let outputs = table.as_ref().map(|table| {
            compact_to_object_store(
                dispatcher,
                table,
                InputOrder::Sorted(&[SORT_COLUMN.to_string()]),
                store.clone(),
                &output_directory,
                &TableColumns::by_name(Vec::new()),
                CompactionSize {
                    row_group_rows: ROW_GROUP_ROWS,
                    target_file_bytes: TARGET_FILE_BYTES,
                    max_waiting_bytes_in_memory: arguments.waiting_mib * MIB,
                },
            )
        });
        let taken = started.elapsed();
        // The watcher has to end before a failure can.
        is_finished.store(true, Ordering::Relaxed);
        let outputs = outputs.unwrap().unwrap();

        let rows_written: i64 = outputs
            .iter()
            .flat_map(|output| &output.row_groups)
            .map(|group| group.num_rows)
            .sum();
        assert_eq!(
            rows_written,
            table.unwrap().total_rows(),
            "every row is written"
        );
        for output in &outputs {
            store
                .delete(&output_directory.resolve(&output.file.path))
                .unwrap();
        }
        (taken, watcher.join().unwrap())
    });
    if let Some(path) = &local_output {
        std::fs::remove_dir(path).unwrap();
    }
    pool.exit();
    (taken, peak)
}

fn main() {
    let arguments = Arguments::parse();
    let store: Arc<dyn ObjectStore> = open_store(&arguments.store).unwrap().into();
    if store.local_root().is_none() {
        limit_remote_reads_to_network_bandwidth();
    }
    let input_directory = arguments.name_input_directory();
    let inputs = prepare_inputs(&arguments, store.as_ref(), &input_directory);
    let input_bytes: u64 = inputs.iter().map(|input| input.size).sum();
    println!(
        "{} files, {} rows, {:.2} GiB",
        inputs.len(),
        arguments.files * arguments.rows_per_file,
        input_bytes as f64 / (1024 * MIB) as f64
    );
    println!(
        "{:>8}{:>10}{:>16}{:>16}",
        "repeat", "seconds", "peak ring GiB", "peak total GiB"
    );
    for repeat in 1..=arguments.repeats {
        let (taken, peak) = measure_compaction(&arguments, &store, &input_directory, &inputs);
        println!(
            "{repeat:>8}{:>10.2}{:>16.2}{:>16.2}",
            taken.as_secs_f64(),
            peak.ring_bytes as f64 / (1024 * MIB) as f64,
            peak.total_bytes as f64 / (1024 * MIB) as f64,
        );
    }
}
