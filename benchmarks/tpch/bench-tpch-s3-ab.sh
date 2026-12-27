#!/usr/bin/env bash
#
# bench-tpch-s3-ab.sh - A/B performance comparison of two pivotdb commits on
# the normalized TPC-H suite read from S3, run on a freshly launched machine.
#
# The tables are not built on the box. They already exist as pivotlake
# datastores in a bucket, one per scale (<datastore-root>/sf1/, sf100/,
# sf1000/), and each side's server serves the measured one in place, with no
# credentials when the bucket is public. Every byte a query reads therefore
# crosses the network, which is what this harness measures and what the
# local-disk harness (bench-tpch-ab.sh) cannot.
#
# Owns the whole box side: checks both commits out of the AMI-baked repo clone,
# mounts the instance-store NVMe for the checkouts and their target dirs,
# builds each side's server (PGO by default, profiled on the sf1 datastore;
# plain release with --mode release), and restores/saves warm cargo target
# dirs from S3 so only the commit diff and the profile-dependent Rust units
# recompile.
#
# The measurement is a cold power run per side and pass: one pivot-bench
# process starts a fresh server and streams the whole suite, each query once,
# a quiet gap between queries. A fresh server has fetched nothing, so the
# first query to touch a file pays for it over the network; later queries
# reuse whatever earlier ones left in the server's file cache. Sides alternate
# within each pass and the per-query cold time is the min across passes.
#
# The gate: any query whose cold time regresses after vs before by at least
# --regression-pct fails the run, as does a missing timing or an output
# mismatch between the two sides.
#
# With --duckdb, DuckDB gets the same stream shape over the same Iceberg
# tables as a reference column via run-duckdb.sh: one fresh duckdb process
# per pass, the same gap between queries, each table a view pinned to the
# metadata file of its current version. Creating the views reads every
# table's metadata and manifests before the stream starts, so the column
# times data reads alone. A query DuckDB fails gets no timing (its cell reads
# "error" when it failed in every pass) and its errors are listed; DuckDB's
# answers, written once untimed, are checked against the after side's, and a
# timing whose answer differs is marked "!". Every DuckDB output is kept under
# <work-dir>/duckdb/. None of it gates.
#
# One pivot-bench drives both servers: the after commit's, since serving an
# existing datastore (--datastore) is the client's feature and the before
# commit may predate it. The client links no engine code, so the choice does
# not touch what is measured.
#
# The box-side machinery it shares with the other A/B harnesses (NVMe mount,
# checkouts, warm-cache restore/save, PGO builds, correctness) lives in
# benchmarks/lib/bench-ab-common.sh.
#
# Meant to be launched detached and polled over ssh, so it writes its PID and
# emits a sentinel on every exit path.
#
# Usage:
#   bench-tpch-s3-ab.sh \
#     --mirror /opt/pivotdb --repo-url <tokenised fetch url> \
#     --before <sha> --after <sha> \
#     --datastore-root s3://bucket [--scale sf100|sf1000] \
#     --cache-prefix s3://bucket/cache \
#     [--mode pgo|release] [--passes 3] [--regression-pct 10] \
#     [--query q06,q12] [--duckdb] [--bench-env 'PIVOT_X=1 PIVOT_Y=true'] \
#     [--report /tmp/ab-report.txt] [--before-label <sha>] [--after-label <sha>]

set -uo pipefail

# The shared library sits in ../lib in the repo and the DuckDB runner next to
# this script, but the workflow ships all three flat into one /tmp directory
# on the box; find them either way.
_here="${BASH_SOURCE[0]%/*}"
_common="$_here/bench-ab-common.sh"
[[ -f "$_common" ]] || _common="$_here/../lib/bench-ab-common.sh"
# shellcheck source=../lib/bench-ab-common.sh
source "$_common"
duckdb_runner="$_here/run-duckdb.sh"

pid_file="${PID_FILE:-/tmp/bench-tpch-s3-ab.pid}"
echo $$ >"$pid_file"
# Fire on every exit path carrying the real exit code, so a poller watching the
# log never hangs on a silent failure.
trap 'echo "=== BENCH-TPCH-S3-AB COMPLETE exit=$? ==="' EXIT
set -e

mirror="/opt/pivotdb"
repo_url=""
before_sha=""
after_sha=""
datastore_root=""
scale="sf100"
# No dataset is synced to the box. The shared library mounts the instance
# store at this path's parent, and the checkouts with their target dirs (well
# over 100GB across the sides, against a 40GB root volume) live under it.
data_root="/mnt/nvme/tpch"
work_dir=""
cache_prefix=""
mode="pgo"
passes=3
regression_pct=10
queries=""
run_duckdb=0
bench_env=""
report="/tmp/ab-report.txt"
before_label="before"
after_label="after"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --mirror)         mirror="$2"; shift 2 ;;
        --repo-url)       repo_url="$2"; shift 2 ;;
        --before)         before_sha="$2"; shift 2 ;;
        --after)          after_sha="$2"; shift 2 ;;
        --datastore-root) datastore_root="$2"; shift 2 ;;
        --scale)          scale="$2"; shift 2 ;;
        --work-dir)       work_dir="$2"; shift 2 ;;
        --cache-prefix)   cache_prefix="$2"; shift 2 ;;
        --mode)           mode="$2"; shift 2 ;;
        --passes)         passes="$2"; shift 2 ;;
        --regression-pct) regression_pct="$2"; shift 2 ;;
        --query)          queries="$2"; shift 2 ;;
        --duckdb)         run_duckdb=1; shift ;;
        # Extra environment for both sides' profiling and measurement runs,
        # space-separated KEY=VALUE pairs, applied identically to keep the
        # comparison like for like.
        --bench-env)      bench_env="$2"; shift 2 ;;
        --report)         report="$2"; shift 2 ;;
        --before-label)   before_label="$2"; shift 2 ;;
        --after-label)    after_label="$2"; shift 2 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

[[ -n "$before_sha" ]] || { echo "error: --before is required" >&2; exit 2; }
[[ -n "$after_sha" ]] || { echo "error: --after is required" >&2; exit 2; }
[[ -n "$datastore_root" ]] || { echo "error: --datastore-root is required" >&2; exit 2; }
if [[ "$mode" != "pgo" && "$mode" != "release" ]]; then
    echo "error: --mode must be pgo or release" >&2
    exit 2
fi
# Fail before the builds, not after them, when the DuckDB column cannot run.
if [[ "$run_duckdb" == "1" ]]; then
    [[ -f "$duckdb_runner" ]] || { echo "error: --duckdb needs $duckdb_runner" >&2; exit 2; }
    command -v duckdb >/dev/null 2>&1 || { echo "error: --duckdb needs duckdb on PATH" >&2; exit 2; }
fi

ab_common_init

work_dir="${work_dir:-$(dirname "$data_root")/ab}"
power_sleep=500
datastore_root="${datastore_root%/}"
pgo_datastore="$datastore_root/sf1/"
measure_datastore="$datastore_root/$scale/"
# Every DuckDB output: each pass's complete stream, the untimed results run and
# its tsvs, and errors.tsv, the first error line of each failed query per
# stream.
duckdb_output_dir="$work_dir/duckdb"
duckdb_errors_file="$duckdb_output_dir/errors.tsv"
duckdb_correctness=""
duckdb_mismatches=""

# Streams one side's whole suite in a single pivot-bench process over a fresh
# server: each query once, ${power_sleep}ms of quiet before the next (with
# --iterations 1 the runner's --sleep fires in its per-query loop, skipping
# the first query). Echoes "<query> <ms>" per line, in suite order.
run_power() {
    local server="$1" dir="$2" out
    out="$("$client" --suite tpch --suite-dir "$dir/benchmarks/tpch" \
        --server-bin "$server" \
        --datastore "$measure_datastore" --query "$queries" \
        --iterations 1 --sleep "$power_sleep" --skip-check 2>&1)" || true
    # Timing lines end in "<ms>ms"; take those alone (the runner also prints a
    # per-query header) without depending on the separator glyph it prints
    # between the query id and the time.
    grep -E "Query q[0-9]+.*[0-9]ms$" <<<"$out" \
        | sed -E 's/^.*Query (q[0-9]+).*[[:space:]]([0-9]+)ms$/\1 \2/'
}

# Reads a run-duckdb.sh output on stdin and splits it by its "=== qNN ==="
# markers. A query whose section names an error yields no timing: DuckDB
# prints a Run Time for a failed statement too, which would pass for a fast
# query. Its first error line is appended to $duckdb_errors_file as
# "<query>\t<label>\t<message>" (an error before the first marker is the
# setup's), and every other query's real time is echoed as "<query> <ms>", in
# stream order.
record_duckdb_stream() {
    local label="$1"
    awk -v label="$label" -v errors_file="$duckdb_errors_file" '
        /^=== q[0-9]+ ===$/ { query = $2; order[n++] = query; next }
        /Error/ {
            name = (query == "" ? "setup" : query)
            if (!(name in failed)) {
                failed[name] = 1
                printf "%s\t%s\t%s\n", name, label, $0 >> errors_file
            }
            next
        }
        /Run Time/ {
            for (i = 1; i <= NF; i++)
                if ($i == "real") { real_ms[query] = int($(i + 1) * 1000); break }
        }
        END {
            for (i = 0; i < n; i++)
                if (!(order[i] in failed) && (order[i] in real_ms))
                    printf "%s %d\n", order[i], real_ms[order[i]]
        }'
}

# The same stream shape for DuckDB via run-duckdb.sh, over the same Iceberg
# tables: one fresh duckdb process streams every query once, the same gap
# between queries, no cache drops inside the stream (the caller drops them
# once before it). Query files come from the after checkout. The process's
# complete output is kept as pass-<pass>.log in $duckdb_output_dir, and a
# runner that fails before its stream (resolving the tables, say) is recorded
# as a setup error. Echoes "<query> <ms>" per line for the queries that ran
# clean.
run_duckdb_power() {
    local pass="$1" out runner_status=0
    out="$(bash "$duckdb_runner" --suite-dir "$after_dir/benchmarks/tpch" \
        --data iceberg --source "$measure_datastore" --query "$queries" \
        --iterations 1 --sleep "$power_sleep" --no-drop-caches \
        --full-output "$duckdb_output_dir/pass-$pass.log" 2>&1)" || runner_status=$?
    if [[ "$runner_status" != "0" ]]; then
        printf 'setup\tpass %s\trun-duckdb.sh exited %s: %s\n' \
            "$pass" "$runner_status" "$(tail -n 1 <<<"$out")" >>"$duckdb_errors_file"
    fi
    record_duckdb_stream "pass $pass" <<<"$out"
}

# Prints the errors $duckdb_errors_file holds for one label, one line each,
# for the log as soon as the stream they came from ends.
print_duckdb_errors() {
    local label="$1"
    awk -F'\t' -v label="$label" '$2 == label { print "    duckdb " $2 " " $1 " failed: " $3 }' \
        "$duckdb_errors_file"
}

# DuckDB's answers, written once and untimed by run-duckdb.sh --write-expected
# into a copy of the after checkout's query files (the after side's own result
# tsvs stay untouched), then compared with the after side's at the tolerance
# the sides are held to. A query DuckDB fails writes no tsv and counts as
# unanswered. Sets duckdb_correctness to the report's verdict and
# duckdb_mismatches to every query whose DuckDB answer differs or is missing.
check_duckdb_results() {
    local results_dir="$duckdb_output_dir/results" comparison comparison_status=0 id stem
    local -a ids=() differing=() unanswered=()
    rm -rf "$results_dir"; mkdir -p "$results_dir"
    cp "$after_dir"/benchmarks/tpch/q*.sql "$results_dir"/
    bash "$duckdb_runner" --suite-dir "$results_dir" --data iceberg \
        --source "$measure_datastore" --query "$queries" --write-expected \
        >"$duckdb_output_dir/results.log" 2>&1 || true
    record_duckdb_stream results <"$duckdb_output_dir/results.log" >/dev/null
    print_duckdb_errors results

    IFS=',' read -ra ids <<<"$queries"
    for id in "${ids[@]}"; do
        printf -v stem 'q%02d' "$((10#${id#q}))"
        [[ -f "$results_dir/$stem.tsv" ]] || unanswered+=("$stem")
    done
    comparison="$(compare_outputs "$results_dir" "$after_dir/benchmarks/tpch" 2>&1)" \
        || comparison_status=$?
    echo "$comparison" >>"$duckdb_output_dir/results.log"
    mapfile -t differing < <(sed -nE 's/^MISMATCH (q[0-9]+)\.tsv:.*/\1/p' <<<"$comparison" | sort -u)

    duckdb_mismatches="$(printf '%s\n' "${differing[@]}" "${unanswered[@]}" | sed '/^$/d' | sort -u | paste -sd,)"
    if [[ "$comparison_status" != "0" && "${#differing[@]}" -eq 0 ]]; then
        duckdb_correctness="comparison failed: $(tail -n 1 <<<"$comparison")"
    elif [[ -z "$duckdb_mismatches" ]]; then
        duckdb_correctness="ok"
    elif [[ "${#unanswered[@]}" -gt 0 ]]; then
        duckdb_correctness="MISMATCH $duckdb_mismatches (no answer: $(IFS=,; echo "${unanswered[*]}"))"
    else
        duckdb_correctness="MISMATCH $duckdb_mismatches"
    fi
}

# Produce a profile for one side on the sf1 datastore: the client drives the
# side's instrumented server, which inherits LLVM_PROFILE_FILE through the
# environment pivot-bench spawns it with and is stopped with SIGINT so it
# flushes its counters. Reading the same remote tables the measurement reads
# puts the object-store paths in the profile. PIVOT_SPIN_LIMIT=0 parks idle
# workers immediately, so the profile records the wait-heavy control-flow mix
# of cold runs deterministically rather than as a timing-dependent draw.
profile_side_over_datastore() {
    local dir="$1" side="$2"
    local prof_dir="$work_dir/prof-$side"
    rm -rf "$prof_dir"; mkdir -p "$prof_dir"
    LLVM_PROFILE_FILE="$prof_dir/%m-%p.profraw" PIVOT_SPIN_LIMIT=0 \
        "$client" --suite tpch --suite-dir "$dir/benchmarks/tpch" \
        --server-bin "$dir/benchmarks/target-pgogen/$host_target/release/pivot" \
        --datastore "$pgo_datastore" --iterations 2 --skip-check >/dev/null
    "$(dirname "$(rustc --print target-libdir)")/bin/llvm-profdata" \
        merge -o "$work_dir/$side-$run_id.profdata" "$prof_dir"
}

# ---------------------------------------------------------------------------
# Phase 0: disk, checkouts.
# ---------------------------------------------------------------------------
mount_nvme
mkdir -p "$work_dir"
if [[ "$run_duckdb" == "1" ]]; then
    rm -rf "$duckdb_output_dir"; mkdir -p "$duckdb_output_dir"
    : >"$duckdb_errors_file"
fi

echo ">>> fetching commits into the baked clone"
if [[ -n "$repo_url" ]]; then
    git -C "$mirror" fetch --quiet "$repo_url" "$before_sha" "$after_sha" \
        || git -C "$mirror" fetch --quiet "$repo_url" '+refs/heads/*:refs/ab/heads/*'
fi
before_dir="$work_dir/before"
after_dir="$work_dir/after"
checkout_side "$before_sha" "$before_dir"
checkout_side "$after_sha" "$after_dir"
install_pinned_toolchains "$before_dir" "$after_dir"

# ---------------------------------------------------------------------------
# Phase 1: cache restore + builds.
# ---------------------------------------------------------------------------
restore_pids=()
restore_cargo_home & restore_pids+=($!)
if [[ "$mode" == "pgo" ]]; then
    restore_cache "pgogen-before" "$before_dir/benchmarks/target-pgogen" & restore_pids+=($!)
    restore_cache "pgogen-after" "$after_dir/benchmarks/target-pgogen" & restore_pids+=($!)
    restore_cache "pgouse-before" "$before_dir/benchmarks/target-pgouse" & restore_pids+=($!)
    restore_cache "pgouse-after" "$after_dir/benchmarks/target-pgouse" & restore_pids+=($!)
    restore_cache "client-before" "$before_dir/benchmarks/target-client" & restore_pids+=($!)
    restore_cache "client-after" "$after_dir/benchmarks/target-client" & restore_pids+=($!)
else
    restore_cache "release-before" "$before_dir/target" & restore_pids+=($!)
    restore_cache "release-after" "$after_dir/target" & restore_pids+=($!)
fi
wait "${restore_pids[@]}"

# The client both sides are driven with. It must know --datastore; a commit
# without it cannot be the after side of this harness.
require_datastore_client() {
    [[ -x "$client" ]] || { echo "error: build produced no $client" >&2; exit 1; }
    if ! "$client" --help | grep -q -- '--datastore'; then
        echo "error: the after commit's pivot-bench has no --datastore; this harness needs an after commit that has it" >&2
        exit 1
    fi
}

if [[ "$mode" == "pgo" ]]; then
    echo ">>> instrumented builds (A and B in parallel)"
    run_on_half_the_cpus 0 build_gen "$before_dir" & b1=$!
    run_on_half_the_cpus 1 build_gen "$after_dir" & b2=$!
    wait "$b1"; wait "$b2"

    client="$after_dir/benchmarks/target-client/release/pivot-bench"
    require_datastore_client
    echo ">>> profiling runs on $pgo_datastore"
    profile_side_over_datastore "$before_dir" before
    profile_side_over_datastore "$after_dir" after

    echo ">>> profile-use builds (A and B in parallel)"
    run_on_half_the_cpus 0 build_use "$before_dir" before & b1=$!
    run_on_half_the_cpus 1 build_use "$after_dir" after & b2=$!
    wait "$b1"; wait "$b2"

    before_server="$before_dir/benchmarks/target-pgouse/$host_target/release/pivot"
    after_server="$after_dir/benchmarks/target-pgouse/$host_target/release/pivot"
else
    echo ">>> release builds (A and B in parallel)"
    run_on_half_the_cpus 0 build_release "$before_dir" & b1=$!
    run_on_half_the_cpus 1 build_release "$after_dir" & b2=$!
    wait "$b1"; wait "$b2"
    client="$after_dir/target/release/pivot-bench"
    require_datastore_client
    before_server="$before_dir/target/release/pivot"
    after_server="$after_dir/target/release/pivot"
fi
for built in "$before_server" "$after_server"; do
    [[ -x "$built" ]] || { echo "error: build produced no $built" >&2; exit 1; }
done

echo ">>> saving warm caches"
save_cache "cargo-home" "$HOME/.cargo" registry git &
if [[ "$mode" == "pgo" ]]; then
    save_cache "pgogen-before" "$before_dir/benchmarks/target-pgogen" &
    save_cache "pgogen-after" "$after_dir/benchmarks/target-pgogen" &
    save_cache "pgouse-before" "$before_dir/benchmarks/target-pgouse" &
    save_cache "pgouse-after" "$after_dir/benchmarks/target-pgouse" &
    save_cache "client-before" "$before_dir/benchmarks/target-client" &
    save_cache "client-after" "$after_dir/benchmarks/target-client" &
else
    save_cache "release-before" "$before_dir/target" &
    save_cache "release-after" "$after_dir/target" &
fi
# Collect the uploads before measuring: they share the network with the
# timed reads.
wait

# ---------------------------------------------------------------------------
# Phase 2: correctness. One untimed full pass per side writes each side's
# result tsvs, which are then compared with a float tolerance (summation order
# makes the last digit unstable); a real mismatch fails the run.
# ---------------------------------------------------------------------------
if [[ -z "$queries" ]]; then
    queries="$(cd "$after_dir/benchmarks/tpch" \
        && ls q*.sql | grep -v -- '-duckdb' | sed 's/\.sql$//' | paste -sd,)"
fi
echo ">>> result capture (queries: $queries)"
"$client" --suite tpch --suite-dir "$before_dir/benchmarks/tpch" \
    --server-bin "$before_server" \
    --datastore "$measure_datastore" --query "$queries" --iterations 1 --update-results >/dev/null
"$client" --suite tpch --suite-dir "$after_dir/benchmarks/tpch" \
    --server-bin "$after_server" \
    --datastore "$measure_datastore" --query "$queries" --iterations 1 --update-results >/dev/null

correctness="ok"
if ! compare_outputs "$before_dir/benchmarks/tpch" "$after_dir/benchmarks/tpch"; then
    correctness="MISMATCH"
fi

if [[ "$run_duckdb" == "1" ]]; then
    echo ">>> duckdb results, untimed, against the after side's"
    check_duckdb_results
    echo "    duckdb results vs after: $duckdb_correctness"
fi

# ---------------------------------------------------------------------------
# Phase 3: measurement, one power stream per side and pass, sides alternating
# within a pass so slow drift in network throughput hits both equally. A
# stream is a single cold sample per query; several passes with a per-query
# min give the gate a stable number. The page cache is dropped before each
# stream so every server starts with its own binary cold as well.
# ---------------------------------------------------------------------------
rows="/tmp/ab-rows.tsv"
: >"$rows"
stream="/tmp/ab-stream.txt"
echo ">>> measuring (power passes=$passes, ${power_sleep}ms between queries, mode=$mode)"
for pass in $(seq "$passes"); do
    drop_caches; sleep 3
    run_power "$before_server" "$before_dir" >"$stream"
    awk -v side=before 'NF == 2 {print $1 "\t" side "\t" $2}' "$stream" >>"$rows"
    echo "    pass $pass before: $(wc -l <"$stream") queries timed"
    drop_caches; sleep 3
    run_power "$after_server" "$after_dir" >"$stream"
    awk -v side=after 'NF == 2 {print $1 "\t" side "\t" $2}' "$stream" >>"$rows"
    echo "    pass $pass after: $(wc -l <"$stream") queries timed"
    if [[ "$run_duckdb" == "1" ]]; then
        drop_caches; sleep 3
        run_duckdb_power "$pass" >"$stream"
        awk -v side=duckdb 'NF == 2 {print $1 "\t" side "\t" $2}' "$stream" >>"$rows"
        echo "    pass $pass duckdb: $(wc -l <"$stream") queries timed," \
            "$(awk -F'\t' -v label="pass $pass" '$2 == label' "$duckdb_errors_file" | wc -l) failed"
        print_duckdb_errors "pass $pass"
    fi
done
# Queries DuckDB failed in at least one timed pass; the table marks those that
# failed in every pass.
duckdb_failed_queries=""
if [[ "$run_duckdb" == "1" ]]; then
    duckdb_failed_queries="$(awk -F'\t' '$2 ~ /^pass / && $1 != "setup" {print $1}' "$duckdb_errors_file" \
        | sort -u | paste -sd,)"
fi

# ---------------------------------------------------------------------------
# Report + gate. Cold, the only number a power stream yields, is the gate.
# DuckDB, when present, is a reference only.
# ---------------------------------------------------------------------------
{
    echo "=== TPC-H S3 A/B: '$before_label' (before) vs '$after_label' (after) ==="
    echo "mode=$mode datastore=$measure_datastore passes=$passes regression_pct=$regression_pct"
    echo "shape: cold power runs; per side and pass, one process starts a fresh server and streams every query once, ${power_sleep}ms apart; cold = per-query min across passes"
    [[ "$run_duckdb" == "1" ]] && echo "duckdb column: $(duckdb --version) over the same Iceberg tables, one process per pass, each view pinned to its table's current metadata file; table metadata and manifests are read when the views are created, before the timed stream"
    [[ -n "$bench_env" ]] && echo "bench_env=$bench_env"
    [[ "$mode" == "release" ]] && echo "NOTE: release mode is non-PGO; numbers carry code-alignment noise, use for iteration only"
    echo "correctness (before vs after, 1e-6 relative): $correctness"
    if [[ "$run_duckdb" == "1" ]]; then
        echo "duckdb results vs after (1e-6 relative): $duckdb_correctness"
        echo "duckdb cells: cold ms, min over the passes it ran clean; '!' = its answer differs from the after side's or it gave none; 'error' = failed in every pass; '-' = no run"
    fi
    echo
} >"$report"

failures="$(awk -F'\t' -v t="$regression_pct" -v duck="$run_duckdb" \
    -v duck_mismatches="$duckdb_mismatches" -v duck_failed_queries="$duckdb_failed_queries" '
function pct(b, a) { b = (b < 1 ? 1 : b); return (a - b) / b * 100 }
function valid(x) { return (x != "") }
function keepmin(arr, k, v) { if (!(k in arr) || v + 0 < arr[k] + 0) arr[k] = v }
BEGIN {
    split(duck_mismatches, listed, ","); for (i in listed) duck_mismatched[listed[i]] = 1
    split(duck_failed_queries, listed, ","); for (i in listed) duck_failed_in_a_pass[listed[i]] = 1
}
{ keepmin(c, $1 "," $2, $3); if (!seen[$1]++) order[n++] = $1 }
END {
    hdr = sprintf("%-5s %8s %8s %8s", "query", "cold_b", "cold_a", "coldD%")
    if (duck == 1) hdr = hdr sprintf("   %8s %7s", "duckdb", "a/dk")
    print hdr "  status" > "/dev/stderr"
    for (i = 0; i < n; i++) {
        q = order[i]
        cb = c[q ",before"]; ca = c[q ",after"]
        status = "ok"; cd = "-"
        if (!valid(cb) || !valid(ca)) {
            status = "ERR"; print q " ERR (missing timing)"
        } else {
            cp = pct(cb, ca); cd = sprintf("%+.1f%%", cp)
            if (cp >= t) { status = "REGRESSION"; print q " cold " cd }
            else if (cp <= -t) status = "improved"
        }
        line = sprintf("%-5s %8s %8s %8s", q, cb, ca, cd)
        if (duck == 1) {
            dc = c[q ",duckdb"]; ratio = "-"; cell = "-"
            if (valid(dc)) {
                cell = dc ((q in duck_mismatched) ? "!" : "")
                if (valid(ca)) ratio = sprintf("%.2fx", (ca + 10) / (dc + 10))
            } else if (q in duck_failed_in_a_pass) {
                cell = "error"
            }
            line = line sprintf("   %8s %7s", cell, ratio)
        }
        print line "  " status > "/dev/stderr"
        if (valid(cb) && valid(ca)) {
            best = (cb < ca ? cb : ca)
            bcl += log((cb + 10) / (best + 10)); acl += log((ca + 10) / (best + 10)); cn++
            sb += cb; sa += ca
        }
    }
    printf "\ntotals: cold before %dms, after %dms (%+.1f%%)\n", sb, sa, pct(sb, sa) > "/dev/stderr"
    printf "cold score, geomean of (t+10ms)/(best+10ms), 1.00 = fastest every query:\n" > "/dev/stderr"
    printf "  before %.3fx  after %.3fx  (%d queries)\n", \
        (cn ? exp(bcl / cn) : 0), (cn ? exp(acl / cn) : 0), cn > "/dev/stderr"
}' "$rows" 2>>"$report")"

{
    echo
    echo "=== failures: cold regressions (>= ${regression_pct}%) or missing timings ==="
    if [[ "$correctness" != "ok" ]]; then echo "output mismatch between sides"; fi
    if [[ -n "$failures" ]]; then echo "$failures"; else echo "none"; fi
    if [[ "$run_duckdb" == "1" ]]; then
        echo
        echo "=== duckdb errors: first error line per query and run (reference only, never gates) ==="
        if [[ -s "$duckdb_errors_file" ]]; then
            sort -s -t "$(printf '\t')" -k1,1 "$duckdb_errors_file" | awk -F'\t' '{ print $1 " " $2 ": " $3 }'
        else
            echo "none"
        fi
        echo "complete duckdb output: $duckdb_output_dir"
    fi
} >>"$report"

cat "$report"
[[ -z "$failures" && "$correctness" == "ok" ]]
