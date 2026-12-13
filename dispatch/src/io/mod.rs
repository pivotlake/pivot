//! I/O subsystem.
//!
//! We use direct I/O (bypassing the kernel page cache) for a few reasons:
//!
//! 1. We need to distinguish real disk reads from memory-satisfied reads.
//!    Our execution engine pipelines IO and CPU work: while the disk is
//!    serving the next batch of pages, workers process already-resident data.
//!    If a "read" silently hits the page cache and returns instantly, the
//!    scheduler sees it as completed IO and eagerly submits more, flooding
//!    the pipeline with new record batches instead of letting workers drain
//!    the ones already in flight (hot in cache).
//!
//! 2. We want explicit control over memory residency and eviction policy,
//!    rather than competing with the OS for the same physical pages.
//!
//! Provides direct I/O reads with platform-specific backends (io_uring on Linux,
//! a blocking pread/pwrite thread pool on other Unix), reading straight into the
//! file cache's 4 KB-aligned slot regions.
//!
//! # Architecture
//!
//! - [`IORequester`] — submits and completes read requests on behalf of dataflows.
//! - [`backend::IOBackend`] — platform-specific submission/completion engine.

mod backend;
pub(crate) mod hardware_queues;

use crate::Identifier;
use crate::memory::cache::MissingExtent;
use crate::memory::{FileBytes, Slab};
use std::fmt::{Debug, Formatter};
use std::fs::{File, OpenOptions};
use std::hash::{Hash, Hasher};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

mod requester;
pub use backend::RingWakeHandle;
pub use requester::{Error as IORequesterError, IORequester, RING_SIZE};

mod operator;
#[cfg(any(test, feature = "test-util"))]
pub use operator::TestOperatorIO;
pub use operator::{
    FileRange, OperatorIO, PendingDirectReadRequest, PendingReadRequest, PendingWriteRequest,
    ReadData, ReadRequestId, ReadResponse, SlabRead, WriteRequestId,
};

mod cached_http;

pub mod disk_cache;
pub use disk_cache::{DiskCache, clear_disk_cache};

pub mod http;

mod read_ahead;
pub use read_ahead::{ReadAheadBudget, ReadAheadCharge, ReadMedium};

mod receive_rate;
pub use receive_rate::{
    ASSUMED_NETWORK_BITS_PER_SECOND, ReceiveRateLimiter, limit_network_receive_rate,
};

/// Which file a local file handle reads: its device and inode. Two handles
/// opened on one file are equal, so what the caches hold for a file serves
/// every later open of it.
///
/// Which file it is stands for what the file holds, because every file read
/// through the caches is treated as immutable: a table's data files are
/// written once, each under a new name, local metadata is published by a
/// rename or a link, and no table format rewrites a data file in place. A
/// file overwritten in place keeps its identity, so what the caches hold for
/// it keeps being served.
///
/// A file the caches hold something for is kept open by them: each cache
/// keys what it holds for a file by a handle to it, and so does each record
/// of where those bytes lie. Its inode is therefore never handed to a new
/// file while they hold anything for it, deleted or not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct LocalFileIdentity {
    device: u64,
    inode: u64,
}

impl LocalFileIdentity {
    fn of(metadata: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

/// A local file descriptor together with which file it reads and the
/// block-device index, both resolved when it was opened. Cloning this wrapper
/// keeps the descriptor alive without repeating either lookup on the I/O
/// submission path.
#[derive(Clone)]
pub struct LocalFile {
    opened: Arc<OpenedLocalFile>,
    identity: LocalFileIdentity,
    device_idx: hardware_queues::DeviceIndex,
}

/// What every clone of a [`LocalFile`] shares.
struct OpenedLocalFile {
    file: File,
    /// The path the file was opened at, kept to tell a person which file
    /// this is. Nothing is read or written through it.
    path: Box<Path>,
}

impl LocalFile {
    /// Wrap a newly opened file, which was opened at `path`, reading its
    /// attributes once: they identify it to the caches and name the block
    /// device its requests queue on.
    pub fn new(file: File, path: &Path) -> std::io::Result<Self> {
        let metadata = file.metadata()?;
        let device_idx = hardware_queues::register_file_device(&metadata)?;
        Ok(Self {
            opened: Arc::new(OpenedLocalFile {
                file,
                path: Box::from(path),
            }),
            identity: LocalFileIdentity::of(&metadata),
            device_idx,
        })
    }

    pub(crate) fn device_idx(&self) -> hardware_queues::DeviceIndex {
        self.device_idx
    }

    /// Attributes of the underlying file - notably its current size, which the
    /// requester consults to tell a read that stopped at end-of-file from one
    /// that genuinely came up short.
    pub(crate) fn metadata(&self) -> std::io::Result<std::fs::Metadata> {
        self.opened.file.metadata()
    }

    /// Write all of `bytes` at `offset`, returning once they are written. For
    /// a write made off the workers, which have a ring to issue theirs on.
    pub(crate) fn write_all_at(&self, bytes: &[u8], offset: u64) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.opened.file, bytes, offset)
    }

    /// Fill `bytes` from `offset`, returning once they are read. For a read
    /// made off the workers, which have a ring to issue theirs on.
    pub(crate) fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.opened.file, bytes, offset)
    }

    #[cfg(test)]
    pub(crate) fn strong_count(&self) -> usize {
        Arc::strong_count(&self.opened)
    }
}

impl AsRawFd for LocalFile {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.opened.file.as_raw_fd()
    }
}

/// An open file the engine can read: a local file (the [`LocalFile`] keeps the
/// descriptor alive for as long as anything — a table, an in-flight request, a
/// cached region — still references it), or a remote HTTP(S) object fetched
/// via range requests.
///
/// This is also the key the [`CompressedCache`](crate::memory::cache::CompressedCache)
/// uses to bucket 2 MB regions, so it must be cheap to `Hash`/`Eq` — the
/// cache's pin re-check runs on every hit. `Local` compares the file's
/// [`LocalFileIdentity`], so every open of one file keys the same
/// regions (and holding the handle in the key means a cached file's inode can
/// never be freed and reused under the cache); `Remote` carries an
/// [`Arc<RemoteFile>`] that compares equal to every other open of the same
/// object.
#[derive(Clone)]
pub enum OpenFile {
    Local(LocalFile),
    Remote(Arc<RemoteFile>),
}

/// The block size a local file opened for direct I/O is read in.
const DIRECT_IO_BLOCK_BYTES: usize = 4096;

impl OpenFile {
    /// The block size a direct read of this file is aligned to: its offset,
    /// its slab's size and its slab's address are multiples of it. A local
    /// file is opened for direct I/O, which reads whole blocks. A range of a
    /// remote object is fetched as it is, so any byte will do.
    pub fn direct_read_block_bytes(&self) -> usize {
        match self {
            OpenFile::Local(_) => DIRECT_IO_BLOCK_BYTES,
            OpenFile::Remote(_) => 1,
        }
    }

    /// Where the file is, for telling a person which file this is: the path
    /// a local file was opened at, or a remote object's host and path. A
    /// remote object's query string is left out, as it can hold a signature.
    pub fn location(&self) -> String {
        match self {
            OpenFile::Local(file) => file.opened.path.display().to_string(),
            // The cache identity is the host and the path with a NUL between
            // them.
            OpenFile::Remote(remote) => remote.cache_identity().replacen('\0', "", 1),
        }
    }
}

impl PartialEq for LocalFile {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
    }
}

impl Eq for LocalFile {}

impl Debug for LocalFile {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Local({})", self.as_raw_fd())
    }
}

impl OpenFile {
    /// An estimate of the memory the open holds, shared by every clone of
    /// it: a local file's descriptor record with the path it was opened at,
    /// or a remote file's record with the strings parsed from its URL.
    pub fn heap_bytes(&self) -> usize {
        let counts_bytes = size_of::<[usize; 2]>();
        match self {
            OpenFile::Local(file) => {
                counts_bytes + size_of::<OpenedLocalFile>() + file.opened.path.as_os_str().len()
            }
            OpenFile::Remote(remote) => {
                counts_bytes
                    + size_of::<RemoteFile>()
                    + remote.host.capacity()
                    + remote.host_header.capacity()
                    + remote.request_target.capacity()
                    + remote.cache_identity.capacity()
            }
        }
    }
}

impl PartialEq for OpenFile {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (OpenFile::Local(a), OpenFile::Local(b)) => a == b,
            (OpenFile::Remote(a), OpenFile::Remote(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for OpenFile {}

impl Hash for OpenFile {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            OpenFile::Local(file) => {
                0u8.hash(state);
                file.identity.hash(state);
            }
            OpenFile::Remote(remote) => {
                1u8.hash(state);
                remote.hash(state);
            }
        }
    }
}

impl Debug for OpenFile {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenFile::Local(file) => file.fmt(f),
            OpenFile::Remote(r) => write!(f, "Remote({})", r.display_url()),
        }
    }
}

/// What authenticates a request to a remote object: the headers a store adds
/// to it, minted per request on the issuing thread from state the store keeps
/// current (a cached bearer token, signing keys the store renews while files
/// opened through it are still being read). Cheap and non-blocking by
/// contract: it reads a cell or computes a signature, never a network round
/// trip. A file whose URL needs no header (anonymous S3, a public URL) carries
/// none. Held in an `Arc` so an [`OpenFile`]/source can be cloned (the
/// work-stealing fetch queue clones each file) while sharing one cell.
pub trait RequestAuth: Send + Sync {
    /// The headers that authenticate one `method` request for `request_target`
    /// (origin form: path and query) against the file's host.
    fn authenticate(
        &self,
        method: &str,
        request_target: &str,
    ) -> std::io::Result<Vec<(String, String)>>;
}

/// A remote HTTP(S) object, parsed once and reused for every range request
/// against it.
///
/// Two opens of one object are equal: `Hash`/`Eq` look only at its
/// [`cache_identity`](Self::cache_identity), as the disk cache does, so what the
/// caches hold for an object keeps serving a reopen. A remote object is never
/// rewritten in place: new data is written under a new name.
///
/// The fields are pre-parsed from the URL at [`open`](Self::open) so the request
/// hot path never re-parses it; the `Url` itself isn't kept.
pub struct RemoteFile {
    /// Bare hostname, without a port. It is what TLS SNI carries and what is
    /// resolved to an address when a connection to the store is opened.
    host: String,
    port: u16,
    /// Value for the `Host:` request header: the bare host, plus the port when
    /// the URL carries a non-default one. An S3 SigV4 signature covers this
    /// exact `host` header, so an S3-compatible endpoint on a custom port
    /// (e.g. MinIO at `localhost:9000`) rejects the request as a signature
    /// mismatch if the port is dropped.
    host_header: String,
    /// Origin-form request target (path + query) for the HTTP request line.
    request_target: String,
    is_https: bool,
    /// Mints the headers that authenticate each request (a bearer token, a
    /// signature; their freshness is the store's concern), or `None` for a URL
    /// that needs none. Read per request, never on the URL's `Hash`/`Eq` path.
    auth: Option<Arc<dyn RequestAuth>>,
    /// Stable object identity for the on-disk cache: the authority (`host` plus
    /// any non-default port) + path, *without* the query string, so a URL whose
    /// query varies between opens (a media parameter, a signature some other
    /// tooling embeds) still maps to one cache file. Including the port keeps
    /// two endpoints that share a host but differ by port (e.g. two MinIO
    /// instances) on separate cache files.
    cache_identity: String,
    /// Total object size in bytes (from the store listing). Lets the disk cache
    /// size its resident-block bitmap exactly, up front.
    size: u64,
}

impl RemoteFile {
    /// Parse `url`. The host is not resolved here: an object needs no address
    /// of its own, only the connection a request for it travels on does.
    /// `auth` mints the headers that authenticate each request, or is `None`
    /// when the URL needs none; `size` is the object's byte length (from the
    /// store listing), carried so the disk cache can size its bitmap exactly.
    pub fn open(url: Url, auth: Option<Arc<dyn RequestAuth>>, size: u64) -> std::io::Result<Self> {
        let host = url
            .host_str()
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "url has no host")
            })?
            .to_string();
        let is_https = match url.scheme() {
            "https" => true,
            "http" => false,
            other => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("unsupported url scheme: {other}"),
                ));
            }
        };
        let port = url.port_or_known_default().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "url has no port")
        })?;

        let path = url.path();

        let mut request_target = path.to_string();
        if let Some(query) = url.query() {
            request_target.push('?');
            request_target.push_str(query);
        }

        // `Url::port()` is `Some` only for an explicit, non-default port — the
        // same condition under which a store's signer signs `host:port`.
        let host_header = match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.clone(),
        };

        // Key the disk cache by the authority (host plus any non-default port) and
        // path, so two endpoints sharing a host but on different ports never
        // collide onto one cache file.
        let cache_identity = format!("{host_header}\0{path}");

        Ok(Self {
            host,
            port,
            host_header,
            request_target,
            is_https,
            auth,
            cache_identity,
            size,
        })
    }

    /// The headers that authenticate one `method` request against this file,
    /// none when its URL needs no header. Cheap and non-blocking: a cached
    /// token read or a signature computed, never a network round trip.
    pub fn authenticate(&self, method: &str) -> std::io::Result<Vec<(String, String)>> {
        match &self.auth {
            Some(auth) => auth.authenticate(method, &self.request_target),
            None => Ok(Vec::new()),
        }
    }

    /// Total object size in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Stable identity (authority + path, no query) for keying the on-disk cache.
    /// See [`cache_identity`](Self::cache_identity) field docs.
    pub fn cache_identity(&self) -> &str {
        &self.cache_identity
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    /// The `Host:` request-header value (host plus a non-default port). Distinct
    /// from [`host`](Self::host), which is the bare hostname for TLS SNI.
    pub fn host_header(&self) -> &str {
        &self.host_header
    }
    pub fn port(&self) -> u16 {
        self.port
    }
    pub fn request_target(&self) -> &str {
        &self.request_target
    }
    pub fn is_https(&self) -> bool {
        self.is_https
    }

    /// The origin URL, reconstructed for display (the parsed `Url` isn't kept).
    /// The port is shown only when non-default.
    fn display_url(&self) -> String {
        let scheme = if self.is_https { "https" } else { "http" };
        let default_port = if self.is_https { 443 } else { 80 };
        let port = self.port;
        if port == default_port {
            format!("{scheme}://{}{}", self.host, self.request_target)
        } else {
            format!("{scheme}://{}:{port}{}", self.host, self.request_target)
        }
    }
}

impl PartialEq for RemoteFile {
    fn eq(&self, other: &Self) -> bool {
        self.cache_identity == other.cache_identity
    }
}

impl Eq for RemoteFile {}

impl Hash for RemoteFile {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cache_identity.hash(state);
    }
}

/// A filesystem read: read `block` from `file` into its pinned cache slot.
/// Owning the [`LocalFile`] keeps the descriptor alive for the read's whole
/// flight and carries its pre-resolved device index.
pub struct FsReadRequest {
    pub file: LocalFile,
    pub block: MissingExtent,
}

/// An asynchronous filesystem write owned by a dataflow operator. `data` stays
/// alive until the shared io_uring reports the write complete, and goes out one
/// run at a time: holding it as runs is what keeps a file's bytes on the ring
/// instead of in one heap allocation.
pub struct FsWriteRequest {
    /// The id [`OperatorIO::write`] handed the operator when it issued this
    /// write, so the operator can match the completion to its own bookkeeping.
    pub id: WriteRequestId,
    pub file: LocalFile,
    /// Where in the file `data` goes. A file an operator produces is written
    /// whole at zero; a spill file is appended to, one write after another.
    pub offset: u64,
    pub data: Arc<FileBytes>,
}

/// A filesystem read that goes around the compressed cache: `slab.size()`
/// bytes at `offset` of `file`, into a slab its issuer supplied, of which
/// `required_len` have to be in the file (see
/// [`SlabRead`](crate::io::SlabRead)). For bytes
/// only their writer reads back, such as a spill file's: a cache fill would
/// widen the read to whole blocks and so into bytes that writes still in
/// flight are changing, and would keep them. The request owns the slab while
/// the read is in flight, so its memory outlives a cancelled issuer.
pub struct FsDirectReadRequest {
    pub file: LocalFile,
    pub offset: u64,
    pub slab: Slab,
    pub required_len: usize,
}

/// A filesystem operation issued by a dataflow operator. Reads and writes use
/// the same worker-local io_uring and operator request/completion path.
pub enum FsRequest {
    Read(FsReadRequest),
    ReadDirect(FsDirectReadRequest),
    Write(FsWriteRequest),
}

impl FsRequest {
    /// Borrow the cache-backed read payload, or return `None` for a write.
    pub fn as_read(&self) -> Option<&FsReadRequest> {
        match self {
            Self::Read(request) => Some(request),
            Self::ReadDirect(_) | Self::Write(_) => None,
        }
    }

    /// The file the operation touches.
    pub fn file(&self) -> &LocalFile {
        match self {
            Self::Read(request) => &request.file,
            Self::ReadDirect(request) => &request.file,
            Self::Write(request) => &request.file,
        }
    }
}

/// A cache-backed HTTP(S) range GET: read `block` from `remote` into its pinned
/// cache slot.
pub struct HttpGetRequest {
    pub remote: Arc<RemoteFile>,
    pub block: MissingExtent,
}

/// An HTTP(S) range GET that goes around the compressed cache and the disk
/// cache: `slab.size()` bytes at `offset` of `remote`, into a slab its issuer
/// supplied, of which `required_len` have to be in the object (see
/// [`SlabRead`](crate::io::SlabRead)). The request owns the slab while the GET
/// is in flight, so its memory outlives a cancelled issuer.
pub struct HttpDirectGetRequest {
    pub remote: Arc<RemoteFile>,
    pub offset: u64,
    pub slab: Slab,
    pub required_len: usize,
}

impl HttpDirectGetRequest {
    /// How many bytes the GET brings back: all of its slab, or as many as
    /// the object has from `offset` on when it ends inside the slab's range.
    pub fn count_bytes_in_object(&self) -> usize {
        (self.slab.size() as u64).min(self.remote.size().saturating_sub(self.offset)) as usize
    }
}

/// An object upload driven by the same per-worker HTTP connection pool and
/// io_uring as range GETs. Always a `PUT`. The body goes out run by run, like a
/// filesystem write's.
pub struct HttpUploadRequest {
    pub remote: Arc<RemoteFile>,
    pub data: Arc<FileBytes>,
}

/// An HTTP operation issued by a dataflow operator. GETs pass through the
/// compressed/disk cache; direct GETs and uploads bypass it but share the same
/// worker-local transport and connection pool.
pub enum HttpRequest {
    Get(HttpGetRequest),
    GetDirect(HttpDirectGetRequest),
    Upload(HttpUploadRequest),
}

/// An I/O request that knows how many bytes it transfers, so stats can total
/// bytes alongside request counts.
pub trait ReadyBytesLen {
    fn ready_bytes_len(&self) -> u64;
}

impl ReadyBytesLen for FsReadRequest {
    fn ready_bytes_len(&self) -> u64 {
        self.block.len() as u64
    }
}

impl ReadyBytesLen for FsDirectReadRequest {
    fn ready_bytes_len(&self) -> u64 {
        self.slab.size() as u64
    }
}

impl ReadyBytesLen for HttpGetRequest {
    fn ready_bytes_len(&self) -> u64 {
        self.block.len() as u64
    }
}

impl ReadyBytesLen for HttpDirectGetRequest {
    fn ready_bytes_len(&self) -> u64 {
        self.slab.size() as u64
    }
}

impl ReadyBytesLen for FsWriteRequest {
    fn ready_bytes_len(&self) -> u64 {
        self.data.len() as u64
    }
}

impl ReadyBytesLen for FsRequest {
    fn ready_bytes_len(&self) -> u64 {
        match self {
            Self::Read(request) => request.ready_bytes_len(),
            Self::ReadDirect(request) => request.ready_bytes_len(),
            Self::Write(request) => request.ready_bytes_len(),
        }
    }
}

impl ReadyBytesLen for HttpUploadRequest {
    fn ready_bytes_len(&self) -> u64 {
        self.data.len() as u64
    }
}

impl ReadyBytesLen for HttpRequest {
    fn ready_bytes_len(&self) -> u64 {
        match self {
            Self::Get(request) => request.ready_bytes_len(),
            Self::GetDirect(request) => request.ready_bytes_len(),
            Self::Upload(request) => request.ready_bytes_len(),
        }
    }
}

/// Associates an I/O request with the dataflow and operator that issued it, so
/// its completion can be routed back to the correct operator.
pub struct DataFlowRequest<R> {
    pub data_flow_id: Identifier,
    pub operator_idx: Identifier,
    pub request: R,
    /// Identity the requester assigns to each physical read it tracks. Writes,
    /// uploads, and callers using the transport API directly leave this unset.
    pub(crate) pending_read_id: Option<Identifier>,
    /// When the issuing dataflow handed this operation off, stamped only when
    /// the query opted into stats. `None` (no clock read) otherwise.
    pub submitted_at: Option<std::time::Instant>,
}

impl<R> DataFlowRequest<R> {
    pub fn new(data_flow_id: Identifier, operator_idx: Identifier, request: R) -> Self {
        Self {
            data_flow_id,
            operator_idx,
            request,
            pending_read_id: None,
            submitted_at: None,
        }
    }

    pub(crate) fn with_pending_read_id(mut self, id: Identifier) -> Self {
        self.pending_read_id = Some(id);
        self
    }

    /// Transform the request payload while preserving its routing and timing.
    pub fn map<T>(self, f: impl FnOnce(R) -> T) -> DataFlowRequest<T> {
        DataFlowRequest {
            data_flow_id: self.data_flow_id,
            operator_idx: self.operator_idx,
            request: f(self.request),
            pending_read_id: self.pending_read_id,
            submitted_at: self.submitted_at,
        }
    }
}

/// How one remote operation is charged across its transports. A GET counts each
/// resident piece as a disk-cache read and each hole as an HTTP fetch; an upload
/// is one HTTP operation with no disk-cache component.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct RemoteSplit {
    pub disk_cache_requests: u64,
    pub disk_cache_bytes: u64,
    pub http_requests: u64,
    pub http_bytes: u64,
}

/// The in-flight time of one remote read, split across the tiers that served it:
/// each piece bills the time from the read's submission to that piece landing, to
/// the cache or the network. Accumulated as the pieces complete and billed when
/// the read finishes, so a read split across both tiers charges each its own wait.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct RemoteReadTime {
    pub disk_cache: Duration,
    pub http: Duration,
    /// How many times a network piece of the read was issued again because its
    /// connection stalled. That wait is part of `http`.
    pub http_reissues: u64,
}

/// One completed I/O operation drained from [`IORequester::completions`], with
/// its originating dataflow/operator attached. Each variant carries the concrete
/// request it finished; a completed cache-backed GET also carries the
/// [`RemoteReadTime`] its pieces accrued.
pub enum Completion {
    FsRead(DataFlowRequest<FsReadRequest>),
    /// A direct read that landed, with the file range it read; its slab has
    /// already gone to the read's response.
    FsReadDirect(DataFlowRequest<FileRange>),
    FsWrite(DataFlowRequest<FsWriteRequest>),
    HttpGet(DataFlowRequest<HttpGetRequest>, RemoteReadTime),
    /// A direct GET that landed, with the range of the object it read and the
    /// time it was in flight; its slab has already gone to the read's response.
    HttpGetDirect(DataFlowRequest<FileRange>, RemoteReadTime),
    HttpUpload(DataFlowRequest<HttpUploadRequest>),
}

/// An operation that failed transport-side — an HTTP operation that exhausted
/// its retries (or hit a non-retryable error), or a disk operation whose CQE
/// came back negative.
/// Carries the dataflow/operator that issued it so the worker can cancel just
/// that dataflow, plus the error to report. Surfaced as the `Err` arm of a
/// per-operation result from [`IORequester::completions`], so one failed operation never
/// aborts the whole completion drain or tears down the worker. The block is
/// left uncommitted.
pub struct FailedIO {
    pub data_flow_id: Identifier,
    pub operator_idx: Identifier,
    pub(crate) pending_read_id: Option<Identifier>,
    pub error: IORequesterError,
}

/// Opens a file for direct (uncached) reads.
///
/// - **Linux**: uses `O_DIRECT`.
/// - **macOS**: uses `F_NOCACHE` (best-effort, not true direct I/O).
/// - **Other**: falls back to normal cached reads.
pub fn open_direct_read(path: &Path) -> std::io::Result<LocalFile> {
    open_direct(OpenOptions::new().read(true), path)
}

/// Creates a file, which must not exist yet, for direct (uncached) reads and
/// writes: every operation on it bypasses the page cache, and so must have
/// its file offset, its length and its memory aligned to the device's block
/// size. Platforms as for [`open_direct_read`].
pub fn create_direct_read_write(path: &Path) -> std::io::Result<LocalFile> {
    open_direct(
        OpenOptions::new().read(true).write(true).create_new(true),
        path,
    )
}

/// Opens `path` as `options` says, bypassing the page cache where the
/// platform can.
fn open_direct(options: &mut OpenOptions, path: &Path) -> std::io::Result<LocalFile> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let file = options.custom_flags(libc::O_DIRECT).open(path)?;
        LocalFile::new(file, path)
    }

    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let file = options.open(path)?;
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
        if rc == -1 {
            return Err(std::io::Error::last_os_error());
        }
        LocalFile::new(file, path)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let file = options.open(path)?;
        LocalFile::new(file, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_local_files_location_is_the_path_it_was_opened_at() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.parquet");
        std::fs::write(&path, b"rows").unwrap();

        let file = OpenFile::Local(LocalFile::new(File::open(&path).unwrap(), &path).unwrap());

        assert_eq!(file.location(), path.display().to_string());
    }

    #[test]
    fn a_remote_files_location_is_its_host_and_path_without_the_query() {
        let url =
            Url::parse("https://bucket.example.com/data/file.parquet?signature=secret").unwrap();

        let file = OpenFile::Remote(Arc::new(RemoteFile::open(url, None, 10).unwrap()));

        assert_eq!(file.location(), "bucket.example.com/data/file.parquet");
    }
}
