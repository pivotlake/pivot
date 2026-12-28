#!/bin/sh
# The linker of a pivot that can load the code of verified functions. Such code calls pivot's
# own crates, so all of them have to be in the executable, also what pivot itself does not
# use, and the names have to be visible from outside.
for argument in "$@"; do
    shift
    case $argument in
    # DuckDB is only called by pivot itself.
    *libduckdb_planner-*.rlib) set -- "$@" "$argument" ;;
    *.rlib) set -- "$@" -Wl,--whole-archive "$argument" -Wl,--no-whole-archive ;;
    -Wl,--gc-sections) ;;
    *) set -- "$@" "$argument" ;;
    esac
done
exec cc "$@" -rdynamic
