#!/usr/bin/env python3
"""Sends a folder of Rust files as the source of a verified function.

    create.py <folder> <function declaration, e.g. "q1()"> <file with the query> [--no-replace]

Speaks the PostgreSQL protocol directly, because psql 18 refuses the upload that follows a
statement which is not COPY.
"""
import io
import socket
import struct
import sys
import tarfile
import time


def read_message(stream):
    kind = stream.read(1)
    if not kind:
        raise SystemExit("the server closed the connection")
    (length,) = struct.unpack("!I", stream.read(4))
    return kind, stream.read(length - 4)


def send(connection, kind, body):
    connection.sendall(kind + struct.pack("!I", len(body) + 4) + body)


def read_error(body):
    fields = dict((part[:1], part[1:].decode()) for part in body.split(b"\0") if part)
    return fields.get(b"M", "unknown error")


def main():
    folder, declaration, query_file = sys.argv[1:4]
    query = open(query_file).read()
    statement = f"CREATE OR REPLACE FUNCTION {declaration} FOR $$ {query} $$ LANGUAGE verus FROM STDIN"
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        tar.add(folder, arcname=".")
    connection = socket.create_connection(("127.0.0.1", 5439))
    stream = connection.makefile("rb")
    startup = struct.pack("!I", 196608) + b"user\0pivot\0database\0bench\0\0"
    connection.sendall(struct.pack("!I", len(startup) + 4) + startup)
    while True:
        kind, body = read_message(stream)
        if kind == b"E":
            raise SystemExit(read_error(body))
        if kind == b"Z":
            break
    started = time.time()
    send(connection, b"Q", statement.encode() + b"\0")
    failed = False
    while True:
        kind, body = read_message(stream)
        if kind == b"G":
            send(connection, b"d", archive.getvalue())
            send(connection, b"c", b"")
        elif kind == b"E":
            print(read_error(body)[: int(sys.argv[4]) if len(sys.argv) > 4 else 8000])
            failed = True
        elif kind == b"C":
            print(body.rstrip(b"\0").decode())
        elif kind == b"Z":
            break
    print(f"{time.time() - started:.1f} s")
    sys.exit(1 if failed else 0)


main()
