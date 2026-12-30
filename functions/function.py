#!/usr/bin/env python3
"""Creates and checks the verified functions of this folder.

    function.py bundle <function folder> <new folder>   write the files that pivot is sent
    function.py create <function folder>                create the function, or replace it
    function.py check  <function folder>                compare its answers with those of its query

A function's `answer_plan.rs` names its modules with `mod name;`. A module is a file of the
function itself (`answer_plan/name.rs`), or one that functions have in common: in the folder
`shared` next to the function, or in `kit`. A name can only be in one of these places.

`create` and `check` need the package `psycopg`, and find the server by the usual variables,
like `PGHOST`.
"""

import io
import pathlib
import re
import sys
import tarfile

KIT = pathlib.Path(__file__).resolve().parent / "kit"


def find_modules(folder):
    """The file of each module that the function in `folder` names."""
    source = (folder / "answer_plan.rs").read_text()
    names = re.findall(r"^(?:pub )?mod (\w+);", source, re.MULTILINE)
    places = [folder / "answer_plan", folder.parent / "shared", KIT]
    modules = {}
    for name in names:
        found = [place / f"{name}.rs" for place in places if (place / f"{name}.rs").exists()]
        if len(found) != 1:
            sys.exit(f"{folder.name}: the module {name} is in {len(found)} places: {found}")
        modules[name] = found[0]
    unused = {path.stem for path in (folder / "answer_plan").glob("*.rs")} - modules.keys()
    if unused:
        sys.exit(f"{folder.name}: answer_plan.rs does not name the modules {sorted(unused)}")
    return modules


def list_files(folder):
    """The files that pivot is sent, by their paths in the archive."""
    files = {"answer_plan.rs": folder / "answer_plan.rs"}
    for name, path in find_modules(folder).items():
        files[f"answer_plan/{name}.rs"] = path
    return files


def bundle(folder, target):
    for name, path in list_files(folder).items():
        (target / name).parent.mkdir(parents=True, exist_ok=True)
        (target / name).write_bytes(path.read_bytes())


def connect():
    """Connects to the server that the usual variables name, like `PGHOST` and `PGUSER`."""
    import psycopg

    return psycopg.connect(autocommit=True)


def create(folder):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        for name, path in list_files(folder).items():
            tar.add(path, arcname=name)
    declaration = (folder / "declaration.sql").read_text().strip()
    statement = f"CREATE OR REPLACE FUNCTION {declaration} LANGUAGE verus FROM STDIN"
    with connect() as connection, connection.cursor() as cursor:
        with cursor.copy(statement) as copy:
            copy.write(archive.getvalue())
    print(f"{folder.name}: created")


def read_rows(connection, path):
    return sorted(map(repr, connection.execute(path.read_text(), prepare=False).fetchall()))


def check(folder):
    """Runs each call of the function, and the query with the same arguments if its file is there.
    The rows are compared without their order, as a query can leave the order of some rows open."""
    differs = False
    with connect() as connection:
        for call in sorted(folder.glob("*call.sql")):
            answer = read_rows(connection, call)
            reference = call.with_name(call.name.removesuffix("call.sql") + "reference.sql")
            if not reference.exists():
                outcome = "not compared"
            elif answer == read_rows(connection, reference):
                outcome = "the same"
            else:
                outcome = "DIFFERENT"
                differs = True
            print(f"{folder.name}/{call.name}: {len(answer)} rows, {outcome}", flush=True)
    if differs:
        sys.exit(1)


def main():
    commands = {"bundle": bundle, "create": create, "check": check}
    if len(sys.argv) < 3 or sys.argv[1] not in commands:
        sys.exit(__doc__)
    commands[sys.argv[1]](*(pathlib.Path(path).resolve() for path in sys.argv[2:]))


main()
