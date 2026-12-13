#!/usr/bin/env bash
#
# run-duckdb.sh — run the TPC-H suite through DuckDB for a side-by-side
# comparison with pivot-bench, either over the SAME normalized parquet
# directories pivot reads (see setup.sql / prep-tpch-data.sh; each base table
# is exposed as a view, so the unmodified official qNN.sql files run as-is),
# over a native DuckDB database of the same data, or over the pivotlake
# Iceberg tables pivot-bench's --datastore serves.
#
# Usage:
#   ./run-duckdb.sh --source ~/tpch-sf100                    # all queries, 1 run
#   ./run-duckdb.sh --source ~/tpch-sf100 --query 12         # just q12
#   ./run-duckdb.sh --source ~/tpch-sf100 --iterations 3     # 3 timed runs each
#   ./run-duckdb.sh --source ~/tpch-sf100 --no-drop-caches   # skip the cache drop
#   ./run-duckdb.sh --source ~/tpch-sf100 --query 12 --write-expected  # write q12.tsv
#   ./run-duckdb.sh --data native --source /mnt/nvme/tpch-native.duckdb --query 12
#   ./run-duckdb.sh --data iceberg --source s3://pivotlake-tpch-iceberg/sf100/
#   ./run-duckdb.sh --source ~/tpch-sf100 --sleep 500        # quiet gap between queries
#
# We always report DuckDB's own `.timer` "Run Time" (query execution only).
#
# --data parquet|native|iceberg  (default parquet)
#   parquet: --source is the dataset root directory; each table is a view over
#     its parquet files.
#   native:  --source is a .duckdb database file holding the base tables (see
#     fetch-native-dbs.sh); opened read-only.
#   iceberg: --source is a pivotlake datastore root on S3 whose tables are
#     Iceberg (s3://bucket/prefix/), read anonymously with the aws cli and
#     DuckDB's iceberg and httpfs extensions. Before anything is timed, each
#     table of the datastore's main schema is resolved to the metadata file of
#     its current version (the highest numbered v<20 digits>.metadata.json in
#     its metadata/ directory, pivot's own rule; pivot writes no
#     version-hint.text) and becomes a view over iceberg_scan of that one
#     file, which spares DuckDB the version lookup a table directory costs on
#     every query. Creating the views reads each table's metadata file,
#     manifest list and manifests, so in per-run mode the timed queries find
#     them cached and fetch only data.
#
# --duckdb-process per-run|per-query|per-iteration  (default per-run)
#   per-run: ONE duckdb process executes the whole query list, so every query
#     after the first reuses DuckDB's warm buffer pool - symmetric with
#     pivot's one server streaming the same list. Gaps (and cache drops,
#     unless --no-drop-caches) are issued from inside the process via .shell.
#   per-query: a fresh duckdb process per query, all of that query's
#     iterations inside it ("single" is accepted as an alias).
#   per-iteration: a FRESH duckdb process per timed iteration (engine-cold,
#     page cache warm after iteration 1).
#
# --full-output FILE (per-run only) also writes the duckdb process's complete
# output to FILE: every result and every error message whole, where stdout
# keeps only the markers, Run Time lines and lines naming an error. DuckDB
# prints a Run Time for a statement that failed too, so a consumer must not
# read a Run Time that follows an error as a timing.
#
# The OS page cache is dropped once before each query (needs root, via sudo),
# so iteration 1 is a true cold read; --no-drop-caches skips that.
#
# Every duckdb process runs with the soft limit on open files raised to the
# hard limit.
#
# --sleep MS leaves a quiet gap before each query but the first (and, in
# per-iteration mode, between a query's iterations), matching pivot-bench's
# --sleep.
#
# --suite-dir overrides where qNN.sql / qNN.tsv live (default: this script's
# own directory), so a shipped copy of this script can run a checkout's suite.
#
# --write-expected runs each query once and writes its rows to the suite's
# qNN.tsv in pivot-bench's exact wire format (tab-separated, no header, NULL as
# empty), so the expected file is an independent oracle rather than pivot
# grading its own output. Queries must carry a total ORDER BY. A query that
# fails leaves no qNN.tsv (DuckDB would leave an empty one, which reads as an
# empty answer); the rest still run, and the script exits 1 naming the failed.

set -euo pipefail

suite_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

source_path=""
queries=""
iterations=1
drop_caches=1
write_expected=0
sleep_ms=0
duckdb_process="per-run"
data="parquet"
full_output_file=""

usage() {
    sed -n '3,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --source)     source_path="$2"; shift 2 ;;
        --suite-dir)  suite_dir="$2"; shift 2 ;;
        --query)      queries="$2"; shift 2 ;;
        --iterations) iterations="$2"; shift 2 ;;
        --sleep)      sleep_ms="$2"; shift 2 ;;
        --data)       data="$2"; shift 2 ;;
        --duckdb-process) duckdb_process="$2"; shift 2 ;;
        --no-drop-caches) drop_caches=0; shift ;;
        --write-expected) write_expected=1; shift ;;
        --full-output) full_output_file="$2"; shift 2 ;;
        -h|--help)    usage 0 ;;
        *) echo "unknown argument: $1" >&2; usage 1 ;;
    esac
done

case "$duckdb_process" in
    per-run|per-query|per-iteration) ;;
    single) duckdb_process="per-query" ;;
    *) echo "error: --duckdb-process must be per-run|per-query|per-iteration (got '$duckdb_process')" >&2; usage 1 ;;
esac

case "$data" in
    parquet|native|iceberg) ;;
    *) echo "error: --data must be parquet|native|iceberg (got '$data')" >&2; usage 1 ;;
esac

if [[ -n "$full_output_file" && ( "$write_expected" == "1" || "$duckdb_process" != "per-run" ) ]]; then
    echo "error: --full-output is for the per-run timed stream" >&2
    exit 1
fi

[[ -n "$source_path" ]] || { echo "error: --source is required" >&2; usage 1; }
case "$data" in
    parquet)
        [[ -d "$source_path" ]] || { echo "error: --source must be the dataset root directory" >&2; exit 1; } ;;
    native)
        [[ -f "$source_path" ]] || { echo "error: --source must be a .duckdb database file" >&2; exit 1; } ;;
    iceberg)
        [[ "$source_path" =~ ^s3://[^/]+ ]] || { echo "error: --source must be an s3:// datastore root" >&2; exit 1; }
        command -v aws >/dev/null 2>&1 || { echo "error: aws cli not found on PATH" >&2; exit 1; } ;;
esac

command -v duckdb >/dev/null 2>&1 || {
    echo "error: duckdb not found on PATH" >&2
    exit 1
}

# DuckDB runs a thread per core, and each holds files and connections of its
# own, so on a machine with many cores the default soft limit on open files
# runs out mid-query. Every duckdb process started below inherits this one.
ulimit -S -n "$(ulimit -H -n)"

flush_page_cache() {
    [[ "$drop_caches" == "1" ]] || return 0
    sync
    echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
}

# Fills session_setup and setup for the pivotlake datastore at source_path.
# The extensions are installed here, outside any timed process, so no download
# lands in a timing. Each table of the main schema becomes a view over
# iceberg_scan of the metadata file of its current version: the datastore's
# manifest names the table's directory, and the version is the highest
# numbered metadata file there, the padded names sorting in version order.
build_iceberg_setup() {
    local root="${source_path%/}/"
    local bucket="${root#s3://}"
    bucket="${bucket%%/*}"
    local key_prefix="${root#"s3://$bucket/"}"
    local region manifest table_locations name location listed_keys current_metadata_key

    duckdb -c "INSTALL iceberg; INSTALL httpfs;" >/dev/null
    region="$(aws s3api head-bucket --no-sign-request --bucket "$bucket" \
        --query BucketRegion --output text)"
    manifest="$(aws s3 cp --no-sign-request --region "$region" --only-show-errors \
        "${root}_pivot_manifest.json" -)"
    table_locations="$(python3 -I -c '
import json, sys
manifest = json.load(sys.stdin)
(main,) = [schema for schema in manifest["schemas"] if schema["name"] == "main"]
for name, table_id in main["table_ids"].items():
    print(name, manifest["table_locations"][table_id])
' <<<"$manifest")"

    # A table's files never change once written (a new version is a new
    # metadata file), so the HTTP metadata cache can stop the HEAD a scan
    # sends before reading a file from repeating on every query.
    session_setup="LOAD iceberg; LOAD httpfs; SET s3_region='$region'; SET enable_http_metadata_cache=true;"$'\n'
    while read -r name location; do
        listed_keys="$(aws s3api list-objects-v2 --no-sign-request --region "$region" \
            --bucket "$bucket" --prefix "$key_prefix$location/metadata/v" \
            --query 'Contents[].Key' --output text)"
        current_metadata_key="$(tr '\t' '\n' <<<"$listed_keys" \
            | { grep -E '/v[0-9]{20}\.metadata\.json$' || true; } | sort | tail -n 1)"
        [[ -n "$current_metadata_key" ]] || {
            echo "error: no metadata file in $root$location/metadata/" >&2
            exit 1
        }
        setup+="CREATE VIEW $name AS SELECT * FROM iceberg_scan('s3://$bucket/$current_metadata_key');"$'\n'
    done <<<"$table_locations"
}

# Statements every duckdb process runs before it reads anything
# (session_setup), and one view per base table (setup). A native database
# already holds the base tables and needs neither.
session_setup=""
setup=""
if [[ "$data" == "parquet" ]]; then
    tables=(lineitem orders customer part partsupp supplier nation region)
    for t in "${tables[@]}"; do
        setup+="CREATE VIEW $t AS SELECT * FROM read_parquet('${source_path%/}/$t/*.parquet');"$'\n'
    done
elif [[ "$data" == "iceberg" ]]; then
    build_iceberg_setup
fi

# Build the list of qNN.sql files to run.
declare -a query_files=()
if [[ -n "$queries" ]]; then
    IFS=',' read -ra ids <<< "$queries"
    for id in "${ids[@]}"; do
        id="${id#q}"
        printf -v stem 'q%02d' "$((10#$id))"
        f="$suite_dir/$stem.sql"
        [[ -f "$f" ]] || { echo "error: no query file $f" >&2; exit 1; }
        query_files+=("$f")
    done
else
    for f in "$suite_dir"/q*.sql; do
        [[ "$f" == *-duckdb.sql ]] && continue
        query_files+=("$f")
    done
fi

echo "duckdb $(duckdb --version)"
echo "source: $source_path"
if [[ "$write_expected" == "1" ]]; then
    echo "queries: ${#query_files[@]}, writing expected .tsv (no timing)"
else
    echo "queries: ${#query_files[@]}, iterations: $iterations"
fi
echo

# Parquet and iceberg modes persist the views into a throwaway .db once, then
# open it fresh each iteration (re-running the session setup, which a .db does
# not keep) with parquet metadata caching on, so a timed run doesn't pay the
# view re-creation. Native mode opens the database itself, read-only so a run
# can never dirty it.
if [[ "$write_expected" != "1" && "$duckdb_process" != "per-run" ]]; then
    if [[ "$data" != "native" ]]; then
        query_db="$(mktemp -u)-tpch.db"
        trap 'rm -f "$query_db" "$query_db".wal' EXIT
        duckdb "$query_db" -c "$session_setup$setup" >/dev/null 2>&1
        iter_cmd=(duckdb "$query_db" -c "${session_setup}SET parquet_metadata_cache=true" -c ".timer on")
    else
        iter_cmd=(duckdb -readonly "$source_path" -c ".timer on")
    fi
fi

# The whole run in one duckdb process: a dot-command script carries the
# markers, gaps, and optional per-query cache drops, so the process (and its
# buffer pool) lives across the list the way pivot's one server does. The
# stdout markers match the per-process modes', so consumers parse all three
# the same way.
if [[ "$write_expected" != "1" && "$duckdb_process" == "per-run" ]]; then
    script="$(mktemp)"
    flush_helper="$(mktemp)"
    trap 'rm -f "$script" "$flush_helper"' EXIT
    printf 'sync\necho 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null\n' >"$flush_helper"
    {
        if [[ "$data" != "native" ]]; then
            printf '%s' "$session_setup$setup"
            echo "SET parquet_metadata_cache=true;"
        fi
        echo ".timer on"
        first=1
        for f in "${query_files[@]}"; do
            stem="$(basename "$f" .sql)"
            [[ -f "$suite_dir/$stem-duckdb.sql" ]] && f="$suite_dir/$stem-duckdb.sql"
            if [[ "$first" != "1" && "${sleep_ms:-0}" -gt 0 ]]; then
                echo ".shell sleep $(awk "BEGIN{print $sleep_ms/1000}")"
            fi
            first=0
            [[ "$drop_caches" == "1" ]] && echo ".shell bash $flush_helper"
            echo ".print === $stem ==="
            for ((i = 1; i <= iterations; i++)); do
                cat "$f"
                echo
            done
        done
    } >"$script"
    run_cmd=(duckdb)
    [[ "$data" == "native" ]] && run_cmd=(duckdb -readonly "$source_path")
    if [[ -n "$full_output_file" ]]; then
        "${run_cmd[@]}" <"$script" 2>&1 | tee "$full_output_file" | grep -E '=== q|Run Time|Error' || true
    else
        "${run_cmd[@]}" <"$script" 2>&1 | grep -E '=== q|Run Time|Error' || true
    fi
    exit 0
fi

queries_timed=0
declare -a unanswered_queries=()
for f in "${query_files[@]}"; do
    stem="$(basename "$f" .sql)"
    [[ -f "$suite_dir/$stem-duckdb.sql" ]] && f="$suite_dir/$stem-duckdb.sql"
    sql="$(cat "$f")"
    echo "=== $stem ==="

    if [[ "$write_expected" == "1" ]]; then
        out_file="$suite_dir/$stem.tsv"
        expected_cmd=(duckdb)
        [[ "$data" == "native" ]] && expected_cmd=(duckdb -readonly "$source_path")
        if printf '%s\n.headers off\n.nullvalue '\'''\''\n.mode tabs\n.output %s\n%s\n' \
            "$session_setup$setup" "$out_file" "$sql" \
            | "${expected_cmd[@]}"; then
            echo "  wrote $out_file ($(wc -l < "$out_file" | tr -d ' ') rows)"
        else
            rm -f "$out_file"
            unanswered_queries+=("$stem")
            echo "  failed, no $out_file written"
        fi
        echo
        continue
    fi

    if [[ "$queries_timed" -gt 0 && "${sleep_ms:-0}" -gt 0 ]]; then
        sleep "$(awk "BEGIN{print $sleep_ms/1000}")"
    fi
    queries_timed=$((queries_timed + 1))

    flush_page_cache
    if [[ "$duckdb_process" == "single" ]]; then
        cmd=("${iter_cmd[@]}")
        for ((i = 1; i <= iterations; i++)); do cmd+=(-c "$sql"); done
        "${cmd[@]}" 2>&1 | grep -E 'Run Time|Error' || true
    else
        for ((i = 1; i <= iterations; i++)); do
            "${iter_cmd[@]}" -c "$sql" 2>&1 | grep -E 'Run Time|Error' || true
            if [[ "${sleep_ms:-0}" -gt 0 && $i -lt $iterations ]]; then
                sleep "$(awk "BEGIN{print $sleep_ms/1000}")"
            fi
        done
    fi
    echo
done

if [[ "${#unanswered_queries[@]}" -gt 0 ]]; then
    echo "error: no expected file for: ${unanswered_queries[*]}" >&2
    exit 1
fi
