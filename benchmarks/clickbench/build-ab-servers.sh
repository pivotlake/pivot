#!/usr/bin/env bash
#
# build-ab-servers.sh - build one PGO pivot binary per side, for bench-ab.sh.
#
# bench-ab.sh measures prebuilt binaries and no longer builds anything; this is
# what builds them. Each side gets its own profile directory, so neither has to
# wipe a shared one and the two profiles cannot be confused for each other. The
# build goes through the pgo.just recipes rather than repeating their RUSTFLAGS,
# so it cannot drift from them.
#
# The two sides share nothing on disk, so their builds run at the same time:
# both instrumented builds, then the two training runs one after the other,
# then both profile-use builds. Each side's output carries its name as a prefix.
#
# Prints `BEFORE_BIN=<path>` and `AFTER_BIN=<path>` on stdout, ready to be
# sourced; all build chatter goes to stderr.
#
# Usage:
#   build-ab-servers.sh --before-dir ~/perf-ab/before --after-dir ~/perf-ab/after \
#       --pgo-subset ~/hits-pgo-subset

set -euo pipefail

before_dir=""
after_dir=""
pgo_subset=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --before-dir)  before_dir="$2"; shift 2 ;;
        --after-dir)   after_dir="$2"; shift 2 ;;
        --pgo-subset)  pgo_subset="$2"; shift 2 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

for req in before_dir after_dir pgo_subset; do
    [[ -n "${!req}" ]] || { echo "error: --${req//_/-} is required" >&2; exit 2; }
done

# Paths may arrive with a leading ~ from a launcher that could not expand it.
expand_tilde() {
    # The "~" patterns match a literal leading tilde in the argument.
    # shellcheck disable=SC2088
    case "$1" in
        "~")   printf '%s' "$HOME" ;;
        "~/"*) printf '%s' "$HOME/${1#\~/}" ;;
        *)     printf '%s' "$1" ;;
    esac
}
before_dir="$(expand_tilde "$before_dir")"
after_dir="$(expand_tilde "$after_dir")"
pgo_subset="$(expand_tilde "$pgo_subset")"

export PATH="$PATH:$HOME/.cargo/bin:$HOME/.local/bin:/usr/local/bin"
export NO_COLOR=1

command -v ld.lld >/dev/null || {
    echo "error: ld.lld is not installed, and the instrumented build links with it" >&2
    echo "       (instrumentation grows the text past the aarch64 128MB branch" >&2
    echo "       range, which GNU ld fails). Install it: sudo apt-get install -y lld" >&2
    exit 2
}

host_target="$(rustc -vV | sed -n 's/^host: //p')"
llvm_profdata="$(dirname "$(rustc --print target-libdir)")/bin/llvm-profdata"

# Each side goes through three stages: instrument the server itself, drive it
# through pivot-bench (a pure pgwire client carrying no engine code and no
# instrumentation), and build the optimized server from the profile the server
# process wrote. Profiling the artifact being measured is what makes the
# profile's symbol names match by construction; PGO matches records to
# functions by exact mangled name, and a mismatch silently disables it.

# Beside the tree, never inside it: the launcher rsyncs each tree with
# --delete and only excludes the target dirs, so a profile directory in
# there would be deleted out from under the build.
print_profile_dir() {
    local tree="$1" side="$2"
    printf '%s' "$(dirname "$tree")/pgo-$side"
}

print_optimized_server_path() {
    local tree="$1"
    printf '%s' "$tree/benchmarks/target-pgouse/$host_target/release/pivot"
}

build_instrumented_server() {
    local tree="$1" side="$2"
    local profile_dir
    profile_dir="$(print_profile_dir "$tree" "$side")"
    rm -rf "$profile_dir"
    mkdir -p "$profile_dir"
    cd "$tree/benchmarks"
    PGO_DIR="$profile_dir" PGO_GEN_TARGET_DIR=target-pgogen \
        just pgo-gen-build build --release -p bin --bin pivot --features unbounded-park
    # The client is a plain build in its own target dir: it takes no
    # profile flags, and sharing a flagged dir would rebuild it for
    # nothing on every flavor switch.
    CARGO_TARGET_DIR=target-client \
        cargo build --release -p benchmarks --bin pivot-bench
}

train_profile() {
    local tree="$1" side="$2"
    local profile_dir
    profile_dir="$(print_profile_dir "$tree" "$side")"
    cd "$tree/benchmarks"
    # LLVM_PROFILE_FILE reaches the instrumented server through the
    # environment pivot-bench spawns it with; the client itself is not
    # instrumented and writes nothing.
    # PIVOT_SPIN_LIMIT=0 parks idle workers immediately instead of
    # spinning, so the profile records the wait-heavy control-flow mix
    # that cold runs on the full dataset execute (where IO waits exhaust
    # any spin budget), and records it deterministically instead of
    # drawing a timing-dependent mix per build.
    LLVM_PROFILE_FILE="$profile_dir/%m-%p.profraw" PIVOT_SPIN_LIMIT=0 \
        "target-client/release/pivot-bench" \
        --server-bin "target-pgogen/$host_target/release/pivot" \
        --source "$pgo_subset" --iterations 2 --skip-check >/dev/null
    "$llvm_profdata" merge -o "$profile_dir/merged.profdata" "$profile_dir"/*.profraw
}

build_optimized_server() {
    local tree="$1" side="$2"
    local profile_dir
    profile_dir="$(print_profile_dir "$tree" "$side")"
    cd "$tree/benchmarks"
    PGO_USE_TARGET_DIR=target-pgouse \
        just pgo-use-with "$profile_dir/merged.profdata" build --release -p bin --bin pivot --features unbounded-park
    # Tripwire for the profile applying at all: the shared pgo-verify recipe
    # (pgo.just), taken from the tree that built this side. This script is
    # shipped standalone to the box's /tmp, so it cannot address a justfile
    # relative to itself; the tree can, and a tree that predates the recipe
    # is skipped with a note rather than failed on a recipe it never had.
    local justfile="$tree/benchmarks/justfile"
    if ! just --justfile "$justfile" --show pgo-verify >/dev/null 2>&1; then
        echo "its tree has no pgo-verify recipe, skipping the profile-overlap check"
        return 0
    fi
    just --justfile "$justfile" pgo-verify \
        "$(print_optimized_server_path "$tree")" "$profile_dir/merged.profdata"
}

# Start one stage for one side in the background, leaving its pid in
# started_stage_pid. Everything the stage prints goes to stderr behind the
# side's name, so two sides running at once stay tellable apart and stdout
# stays reserved for the final paths. The stage runs in its own subshell: its
# `cd` stays local, and its first failing command ends it. The braces make the
# background job's status the pipeline's, where pipefail carries a stage
# failure past the prefixing sed.
start_stage() {
    local stage_function="$1" tree="$2" side="$3"
    { ( "$stage_function" "$tree" "$side" ) 2>&1 | sed -u "s/^/[$side] /" >&2; } &
    started_stage_pid=$!
}

# Wait for both sides before judging either, so a failure on one side never
# leaves the other side's stage running behind an exited script.
finish_both_stages() {
    local stage_name="$1" before_pid="$2" after_pid="$3"
    local before_status=0 after_status=0
    wait "$before_pid" || before_status=$?
    wait "$after_pid" || after_status=$?
    if (( before_status != 0 )); then
        echo "error: the $stage_name failed for the before server" >&2
    fi
    if (( after_status != 0 )); then
        echo "error: the $stage_name failed for the after server" >&2
    fi
    (( before_status == 0 && after_status == 0 )) || exit 1
}

run_stage_for_both_sides_in_parallel() {
    local stage_function="$1" stage_name="$2"
    echo ">>> $stage_name (BEFORE and AFTER in parallel)" >&2
    start_stage "$stage_function" "$before_dir" before
    local before_pid="$started_stage_pid"
    start_stage "$stage_function" "$after_dir" after
    local after_pid="$started_stage_pid"
    finish_both_stages "$stage_name" "$before_pid" "$after_pid"
}

run_stage_for_each_side_in_turn() {
    local stage_function="$1" stage_name="$2"
    local side tree
    for side in before after; do
        echo ">>> $stage_name ($side)" >&2
        tree="$before_dir"
        [[ "$side" == after ]] && tree="$after_dir"
        start_stage "$stage_function" "$tree" "$side"
        if ! wait "$started_stage_pid"; then
            echo "error: the $stage_name failed for the $side server" >&2
            exit 1
        fi
    done
}

run_stage_for_both_sides_in_parallel build_instrumented_server "instrumented build"
# One side at a time: a training run records how the server behaves under the
# workload, and a second server competing for the machine would change the
# control-flow mix the profile captures.
run_stage_for_each_side_in_turn train_profile "training run"
run_stage_for_both_sides_in_parallel build_optimized_server "profile-use build"

before_bin="$(print_optimized_server_path "$before_dir")"
after_bin="$(print_optimized_server_path "$after_dir")"

for built in "$before_bin" "$after_bin"; do
    [[ -x "$built" ]] || { echo "error: expected a server at $built" >&2; exit 1; }
done

printf 'BEFORE_BIN=%s\n' "$before_bin"
printf 'AFTER_BIN=%s\n' "$after_bin"
