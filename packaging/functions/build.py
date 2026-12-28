#!/usr/bin/env python3
"""Builds a pivot that can load verified functions, and the tools that check and compile them.

    packaging/functions/build.py --verus <folder> --output <folder>

`--verus` is an unpacked release of Verus, the one that `vstd` in sql-semantics/Cargo.toml
belongs to. rustup has to have the Rust release that this Verus is built for, besides the one
that builds pivot.

The output folder gets the executable `pivot` and the folder `function-tools`, which the
setting `function_tools` of the server names. The two belong together: code that is compiled
for one build of pivot cannot run in another.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SEMANTICS = "sql-semantics"
EXPORTED_SEMANTICS = "libsql_semantics.rmeta"


def run(command, **options):
    """Runs a command in the folder of the repository, and returns what it prints."""
    command = [str(argument) for argument in command]
    print("+", " ".join(command), file=sys.stderr)
    options = {"cwd": ROOT, "stdout": subprocess.PIPE, "text": True, **options}
    return subprocess.run(command, check=True, **options).stdout


class Artifacts:
    """What Cargo has built: an executable, and libraries by the ids of their packages."""

    def __init__(self, cargo_command, compiler_arguments=(), environment=None):
        messages = run(
            [*cargo_command, "--message-format=json-render-diagnostics", *compiler_arguments],
            env=dict(os.environ, **(environment or {})),
        )
        self.executable = None
        self.libraries = {}
        for message in map(json.loads, messages.splitlines()):
            if message["reason"] != "compiler-artifact":
                continue
            if message["executable"]:
                self.executable = Path(message["executable"])
            # The metadata of a library is enough to compile something that uses it. A macro
            # is a library that the compiler loads.
            files = [Path(file) for file in message["filenames"]]
            files = {file for file in files if file.suffix in (".rmeta", ".so")}
            self.libraries.setdefault(message["package_id"], set()).update(files)

    def copy_libraries(self, folder):
        folder.mkdir(parents=True)
        for file in set().union(*self.libraries.values()):
            shutil.copy(file, folder)

    def find_libraries(self, packages):
        """The names of the files of `packages`, which are given by their names in Rust."""
        found = {}
        for name, package in packages.items():
            files = self.libraries[package]
            if len(files) != 1:
                sys.exit(f"expected one library for {name}, but there are {sorted(files)}")
            found[name] = next(iter(files)).name
        return found


def find_packages():
    """The ids of sql-semantics and of what it uses, by their names in Rust."""
    metadata = json.loads(run(["cargo", "metadata", "--format-version=1"]))
    [package] = [p["id"] for p in metadata["packages"] if p["name"] == SEMANTICS]
    [node] = [n for n in metadata["resolve"]["nodes"] if n["id"] == package]
    packages = {"sql_semantics": package}
    for dependency in node["deps"]:
        if any(kind["kind"] is None for kind in dependency["dep_kinds"]):
            packages[dependency["name"]] = dependency["pkg"]
    return packages


def copy_rust(version, folder, host, programs):
    """Copies the part of a Rust release that compiles for this machine."""
    release = Path(run(["rustup", "which", "--toolchain", version, "rustc"]).strip()).parents[1]
    standard_library = f"lib/rustlib/{host}/lib"
    shutil.copytree(release / standard_library, folder / standard_library)
    libraries = (release / "lib").glob("*.so*")
    for file in [*(release / program for program in programs), *libraries]:
        copy = folder / file.relative_to(release)
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(file, copy)


def read_processor_flags(host):
    """Which processor pivot is compiled for, as arguments of the compiler."""
    if "RUSTFLAGS" in os.environ:
        flags = os.environ["RUSTFLAGS"].split()
    else:
        config = tomllib.loads((ROOT / ".cargo/config.toml").read_text())
        flags = config["target"][host]["rustflags"]
    return [flag for flag in flags if flag.startswith("-Ctarget-")]


def build_server(profile):
    linker = Path(__file__).resolve().with_name("link.sh")
    command = ["cargo", "rustc", "--package=bin", "--bin=pivot", f"--profile={profile}"]
    return Artifacts(command, ["--", f"-Clinker={linker}", "-Clinker-flavor=gcc"])


def export_semantics(folder, libraries):
    """Compiles sql-semantics with Verus, so that Verus can check code that uses it."""
    known = [f"--extern={name}={folder}/libraries/{file}" for name, file in libraries.items()]
    verus = [folder / "verus/rust_verify", "--sysroot", folder / "rust", "--no-verify"]
    run(
        [
            *verus,
            *["--compile", "--crate-type=lib", "--crate-name=sql_semantics", "--edition=2024"],
            *[f"-Ldependency={folder}/libraries", *known, "--emit=metadata"],
            *["--export", folder / "libraries/sql_semantics.vir"],
            *["-o", folder / "libraries" / EXPORTED_SEMANTICS, f"{SEMANTICS}/src/lib.rs"],
        ],
        env=dict(
            os.environ,
            LD_LIBRARY_PATH=str(folder / "rust/lib"),
            VERUS_Z3_PATH=str(folder / "verus/z3"),
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--verus", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--profile", default="release")
    arguments = parser.parse_args()
    output = arguments.output.resolve()
    tools = output / "function-tools"
    if tools.exists():
        sys.exit(f"{tools} exists already")

    rust = tomllib.loads((ROOT / "rust-toolchain.toml").read_text())["toolchain"]["channel"]
    verus = json.loads((arguments.verus / "version.json").read_text())["verus"]
    rust_of_verus = verus["toolchain"].split()[0]
    compiler = run(["rustup", "run", rust, "rustc", "--version", "--verbose"])
    [host] = [line.split()[1] for line in compiler.splitlines() if line.startswith("host:")]
    linker = f"lib/rustlib/{host}/bin/rust-lld"
    packages = find_packages()

    server = build_server(arguments.profile)
    copy_rust(rust, tools / "compile/rust", host, ["bin/rustc", linker])
    server.copy_libraries(tools / "compile/libraries")
    shutil.copy(server.executable, output / "pivot")

    # Verus brings its own `vstd`, and compiles sql-semantics itself.
    semantics = packages["sql_semantics"]
    used = {name: package for name, package in packages.items() if package != semantics}
    del used["vstd"]
    checked = Artifacts(
        ["cargo", "check", f"--package={SEMANTICS}", "--target-dir=target/verus"],
        environment={"RUSTUP_TOOLCHAIN": rust_of_verus},
    )
    check_libraries = checked.find_libraries(used)
    del checked.libraries[semantics]
    copy_rust(rust_of_verus, tools / "check/rust", host, [])
    shutil.copytree(arguments.verus, tools / "check/verus")
    checked.copy_libraries(tools / "check/libraries")
    export_semantics(tools / "check", check_libraries)
    check_libraries["sql_semantics"] = EXPORTED_SEMANTICS

    contents = {
        "server_sha256": hashlib.sha256((output / "pivot").read_bytes()).hexdigest(),
        "check_libraries": check_libraries,
        "compile_libraries": server.find_libraries(packages),
        "processor_flags": read_processor_flags(host),
        "linker": linker,
    }
    (tools / "contents.yaml").write_text(json.dumps(contents, indent=2) + "\n")


if __name__ == "__main__":
    main()
