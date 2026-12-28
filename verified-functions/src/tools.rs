//! Checks the source of a function with Verus and compiles it, each in a process of its own.

use crate::definition::FunctionDefinition;
use crate::library::load_create_chain;
use crate::source::{CompiledFile, FunctionSource, LIBRARY_FILE, SourceError};
use crate::verified_function::VerifiedFunction;
use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde::Deserialize;
use sha2::{Digest, Sha256};
#[cfg(target_arch = "x86_64")]
use sql_semantics::simd::avx512;
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::Duration;
use thiserror::Error;
use tokio::process::Command;
use tokio::sync::Semaphore;

/// How long Verus can take for one function.
const MAX_CHECK_TIME: Duration = Duration::from_secs(600);

/// How long the compiler can take for one function.
const MAX_COMPILE_TIME: Duration = Duration::from_secs(300);

/// How much memory each process of Verus and of the compiler can ask for.
const MAX_PROCESS_MEMORY: u64 = 8 * 1024 * 1024 * 1024;

/// How many parts of a proof Verus checks at once.
const CHECK_THREADS: usize = 4;

/// How many letters of what Verus or the compiler says are passed on.
const MAX_REPORT_LETTERS: usize = 64 * 1024;

/// What an agent's crate is called. Verus and the compiler both need a name.
const CRATE_NAME: &str = "verified_function";

#[derive(Debug, Error)]
pub enum ToolsError {
    #[error("cannot read {path}: {error}")]
    Unreadable { path: PathBuf, error: io::Error },
    #[error("cannot read {path}: {error}")]
    InvalidList {
        path: PathBuf,
        error: serde_yaml_ng::Error,
    },
    #[error("the tools in {0} belong to another build of pivot")]
    OtherServer(PathBuf),
}

#[derive(Debug, Error)]
pub enum CreationError {
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error("the code is not proved to return the rows of the function:\n{0}")]
    NotProved(String),
    #[error("cannot compile the function:\n{0}")]
    NotCompiled(String),
    #[error("{tool} did not finish within {} seconds", .limit.as_secs())]
    TooSlow { tool: &'static str, limit: Duration },
    #[error("cannot run {tool}: {error}")]
    NotRun {
        tool: &'static str,
        error: io::Error,
    },
    #[error("cannot write the source of the function: {0}")]
    Unwritable(io::Error),
    #[error("cannot load the function: {0}")]
    NotLoaded(#[from] libloading::Error),
}

/// Verus, the compiler, and the libraries that both need to know this build of pivot.
/// `packaging/functions/build.py` puts them into a folder.
#[derive(Debug)]
pub struct FunctionTools {
    folder: PathBuf,
    contents: Contents,
    /// One function is created at a time, to leave the machine to the queries.
    turn: Semaphore,
}

/// The file `contents.yaml` in the folder.
#[derive(Debug, Deserialize)]
struct Contents {
    /// The SHA-256 of the executable that the libraries were taken from. Code that is compiled
    /// for another one would take its data for something else.
    server_sha256: String,
    /// Files in the folder `check/libraries`, by the names of their crates.
    check_libraries: BTreeMap<String, String>,
    /// Files in the folder `compile/libraries`, by the names of their crates.
    compile_libraries: BTreeMap<String, String>,
    /// Which processor the server is compiled for, as arguments of the compiler.
    processor_flags: Vec<String>,
    /// The linker, in the folder of the compiler.
    linker: String,
}

impl FunctionTools {
    /// Opens the tools in `folder`, if they are for the executable that is running.
    pub fn open(folder: &Path) -> Result<Self, ToolsError> {
        let read = |path: PathBuf| match fs::read(&path) {
            Ok(content) => Ok((path, content)),
            Err(error) => Err(ToolsError::Unreadable { path, error }),
        };
        let (path, list) = read(folder.join("contents.yaml"))?;
        let contents: Contents = serde_yaml_ng::from_slice(&list)
            .map_err(|error| ToolsError::InvalidList { path, error })?;
        let (_, server) = read(PathBuf::from("/proc/self/exe"))?;
        let hash = Sha256::digest(&server);
        let hash: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
        if hash != contents.server_sha256 {
            return Err(ToolsError::OtherServer(folder.to_path_buf()));
        }
        Ok(Self {
            folder: folder.to_path_buf(),
            contents,
            turn: Semaphore::new(1),
        })
    }

    /// Has Verus prove that `source` returns the rows of `definition`, then compiles and
    /// loads it.
    pub async fn create_function(
        &self,
        definition: FunctionDefinition,
        source: &FunctionSource,
    ) -> Result<VerifiedFunction, CreationError> {
        let _turn = self.turn.acquire().await.expect("it is never closed");
        let folder = tempfile::tempdir().map_err(CreationError::Unwritable)?;
        let mut files = source.files().clone();
        files.insert(LIBRARY_FILE.to_string(), definition.write_library());
        self.check(&folder.path().join("check"), &files).await?;
        let library = self.compile(&folder.path().join("compile"), &files).await?;
        Ok(VerifiedFunction::new(
            definition,
            load_create_chain(&library)?,
        ))
    }

    async fn check(
        &self,
        source: &Path,
        files: &BTreeMap<String, String>,
    ) -> Result<(), CreationError> {
        write_files(source, files).map_err(CreationError::Unwritable)?;
        let check = self.folder.join("check");
        let libraries = check.join("libraries");
        let mut verus = Command::new(check.join("verus/rust_verify"));
        verus
            .env_clear()
            .env("LD_LIBRARY_PATH", check.join("rust/lib"))
            .env("VERUS_Z3_PATH", check.join("verus/z3"))
            .arg("--sysroot")
            .arg(check.join("rust"))
            .args(["--crate-type=lib", "--edition=2024", "--no-cheating"])
            .args(["--crate-name", CRATE_NAME])
            .args(["--num-threads", &CHECK_THREADS.to_string()])
            .args(["--triggers-mode", "silent"])
            .arg(format!(
                "--import=sql_semantics={}",
                libraries.join("sql_semantics.vir").display()
            ));
        add_libraries(&mut verus, &libraries, &self.contents.check_libraries);
        verus.arg(LIBRARY_FILE).current_dir(source);
        let output = run_with_limits("Verus", MAX_CHECK_TIME, verus).await?;
        let results = String::from_utf8_lossy(&output.stdout);
        let is_proved = results.lines().any(|line| {
            line.starts_with("verification results::") && line.contains(" verified, 0 errors")
        });
        if output.status.success() && is_proved {
            Ok(())
        } else {
            let mut report = output.stderr;
            report.extend(output.stdout);
            Err(CreationError::NotProved(shorten_report(&report)))
        }
    }

    /// Compiles `files` into a library that the server can load, and returns its path.
    async fn compile(
        &self,
        source: &Path,
        files: &BTreeMap<String, String>,
    ) -> Result<PathBuf, CreationError> {
        // `lib.rs` says itself what is only there for the proof.
        write_files(source, files).map_err(CreationError::Unwritable)?;
        let mut compiled_files = BTreeMap::new();
        for (path, text) in files.iter().filter(|(path, _)| *path != LIBRARY_FILE) {
            compiled_files.insert(path.clone(), CompiledFile::new(path, text)?);
        }
        let object = source.join("function.o");
        loop {
            for (path, file) in &compiled_files {
                fs::write(source.join(path), file.write()).map_err(CreationError::Unwritable)?;
            }
            let errors = self.run_compiler(source, &object).await?;
            if errors.is_empty() {
                break;
            }
            let mut has_replaced = false;
            for place in errors.iter().flat_map(CompilerError::unknown_imports) {
                if let Some(file) = compiled_files.get_mut(&place.file_name) {
                    has_replaced |= file.replace_import(place.line_start);
                }
            }
            if !has_replaced {
                let report: String = errors.into_iter().map(|error| error.rendered).collect();
                let report = shorten_report(report.as_bytes());
                return Err(CreationError::NotCompiled(report));
            }
        }
        let library = source.join("function.so");
        let mut linker = Command::new(self.folder.join("compile/rust").join(&self.contents.linker));
        linker
            .env_clear()
            .args(["-flavor", "gnu", "-shared"])
            .arg(&object)
            .arg("-o")
            .arg(&library);
        let output = run_with_limits("the linker", MAX_COMPILE_TIME, linker).await?;
        if !output.status.success() {
            return Err(CreationError::NotCompiled(shorten_report(&output.stderr)));
        }
        Ok(library)
    }

    /// Compiles `lib.rs` in the folder `source` into `object`. Returns what is wrong with it.
    async fn run_compiler(
        &self,
        source: &Path,
        object: &Path,
    ) -> Result<Vec<CompilerError>, CreationError> {
        let compile = self.folder.join("compile");
        let mut compiler = Command::new(compile.join("rust/bin/rustc"));
        compiler
            .env_clear()
            .args(["--crate-type=lib", "--edition=2024"])
            .args(["--crate-name", CRATE_NAME])
            .arg(format!("--emit=obj={}", object.display()))
            .args([
                "-Copt-level=3",
                "-Ccodegen-units=1",
                "-Crelocation-model=pic",
            ])
            .args(&self.contents.processor_flags)
            .args(list_wider_flags())
            // Two functions that are loaded at once have different types, also if they have
            // the same names.
            .arg(format!("-Cmetadata={}", source.display()))
            .args(["--check-cfg=cfg(verus_only)", "--cap-lints=allow"])
            .arg("--error-format=json");
        let libraries = compile.join("libraries");
        add_libraries(&mut compiler, &libraries, &self.contents.compile_libraries);
        compiler.arg(LIBRARY_FILE).current_dir(source);
        let output = run_with_limits("the compiler", MAX_COMPILE_TIME, compiler).await?;
        if output.status.success() {
            return Ok(Vec::new());
        }
        let report = String::from_utf8_lossy(&output.stderr);
        let messages = report
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok());
        let errors: Vec<CompilerError> = messages
            .filter(|message: &CompilerError| message.level == "error")
            .collect();
        if errors.is_empty() {
            return Err(CreationError::NotCompiled(shorten_report(&output.stderr)));
        }
        Ok(errors)
    }
}

/// A message of the compiler.
#[derive(Debug, Deserialize)]
struct CompilerError {
    level: String,
    code: Option<ErrorCode>,
    /// The message as it is shown to people.
    rendered: String,
    spans: Vec<Place>,
}

#[derive(Debug, Deserialize)]
struct ErrorCode {
    code: String,
}

#[derive(Debug, Deserialize)]
struct Place {
    file_name: String,
    line_start: usize,
    is_primary: bool,
}

impl CompilerError {
    /// Where the source imports something that the compiler does not know.
    fn unknown_imports(&self) -> impl Iterator<Item = &Place> {
        let is_about_names = self
            .code
            .as_ref()
            .is_some_and(|code| ["E0432", "E0433"].contains(&code.code.as_str()));
        let places = self.spans.iter();
        places.filter(move |place| is_about_names && place.is_primary)
    }
}

fn write_files(folder: &Path, files: &BTreeMap<String, String>) -> io::Result<()> {
    for (path, text) in files {
        let path = folder.join(path);
        fs::create_dir_all(path.parent().expect("it is in the folder"))?;
        fs::write(path, text)?;
    }
    Ok(())
}

/// Arguments of the compiler for the instructions that this processor has, but not every one that
/// pivot runs on. A function can use them because it is only loaded where it was compiled.
fn list_wider_flags() -> Vec<String> {
    #[cfg(target_arch = "x86_64")]
    if avx512::has_avx512() {
        let features = avx512::FEATURES.iter();
        return features
            .map(|feature| format!("-Ctarget-feature=+{feature}"))
            .collect();
    }
    Vec::new()
}

/// Tells Verus or the compiler where the libraries are that a function uses.
fn add_libraries(command: &mut Command, folder: &Path, libraries: &BTreeMap<String, String>) {
    command.arg(format!("-Ldependency={}", folder.display()));
    for (name, file) in libraries {
        command.arg(format!("--extern={name}={}", folder.join(file).display()));
    }
}

/// Stops the processes that a command started, also if nothing waits for it anymore.
struct ProcessGroup(Pid);

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        // It fails if all of them have ended.
        let _ = killpg(self.0, Signal::SIGKILL);
    }
}

/// Limits the memory of a process that has started, and of the ones that it starts from now on.
///
/// Setting the limit before it starts would need a `fork` of the server, which copies the
/// buffers that the kernel reads into at that moment.
fn limit_memory(process: i32) -> io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: MAX_PROCESS_MEMORY,
        rlim_max: MAX_PROCESS_MEMORY,
    };
    // SAFETY: `limit` lives until the call returns, and the old limit is not asked for.
    let result = unsafe { libc::prlimit(process, libc::RLIMIT_AS, &limit, std::ptr::null_mut()) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

async fn run_with_limits(
    tool: &'static str,
    limit: Duration,
    mut command: Command,
) -> Result<Output, CreationError> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let not_run = |error| CreationError::NotRun { tool, error };
    let process = command.spawn().map_err(not_run)?;
    let id = process.id().expect("nothing has waited for it yet") as i32;
    let _group = ProcessGroup(Pid::from_raw(id));
    limit_memory(id).map_err(not_run)?;
    match tokio::time::timeout(limit, process.wait_with_output()).await {
        Ok(output) => output.map_err(not_run),
        Err(_) => Err(CreationError::TooSlow { tool, limit }),
    }
}

/// The start of `report`, which is where the first error is.
fn shorten_report(report: &[u8]) -> String {
    let report = String::from_utf8_lossy(report);
    match report.char_indices().nth(MAX_REPORT_LETTERS) {
        Some((end, _)) => format!("{}\n...", &report[..end]),
        None => report.trim().to_string(),
    }
}
