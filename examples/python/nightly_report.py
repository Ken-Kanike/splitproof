#!/usr/bin/env python3
"""Splitproof beside the SQL database that you already have.

Several copies of this worker run on different machines, so that one can fail.
Only one of them may do the work at a time. Splitproof decides which one, and
the results go into your own database, together with the token of the lease. The
database refuses a token older than one it has seen. So even a worker that froze
and wakes up later cannot overwrite the work of its successor.

    scripts/cluster.sh start
    examples/python/nightly_report.py --name a &
    examples/python/nightly_report.py --name b

Then stop one of the two, or run scripts/cluster.sh kill-leader. By default it
writes to a SQLite file. For PostgreSQL, install psycopg and add for example
--postgres "host=localhost dbname=shop".
"""

import argparse
import contextlib
import sqlite3
import time

from lease import Lease
from splitproof import Client

TABLES = [
    "CREATE TABLE IF NOT EXISTS fences (name TEXT PRIMARY KEY, token BIGINT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS reports (number BIGINT PRIMARY KEY, worker TEXT NOT NULL, token BIGINT NOT NULL)",
]


class TooLate(Exception):
    """Another worker has taken over since this one got its lease."""


class Store:
    """The database that you already have. mark is how its driver writes a
    parameter: ? for SQLite and %s for PostgreSQL."""

    def __init__(self, connection, mark):
        self._connection, self._mark = connection, mark

    def prepare(self, name):
        with self._transaction() as sql:
            for table in TABLES:
                sql(table)
            sql("INSERT INTO fences (name, token) VALUES (?, 0) ON CONFLICT (name) DO NOTHING", name)

    def write_report(self, name, worker, token):
        """Writes the next report, unless the token is too old. Both happen in
        one transaction, so nobody can get in between."""
        with self._transaction() as sql:
            fence = sql("UPDATE fences SET token = ? WHERE name = ? AND token <= ?", token, name, token)
            if fence.rowcount != 1:
                raise TooLate(f"token {token} is out of date")
            number = sql("SELECT COALESCE(MAX(number), 0) + 1 FROM reports").fetchone()[0]
            sql("INSERT INTO reports (number, worker, token) VALUES (?, ?, ?)", number, worker, token)
            return number

    def reports(self):
        with self._transaction() as sql:
            return sql("SELECT number, worker, token FROM reports ORDER BY number").fetchall()

    @contextlib.contextmanager
    def _transaction(self):
        cursor = self._connection.cursor()

        def sql(text, *values):
            cursor.execute(text.replace("?", self._mark), values)
            return cursor

        try:
            yield sql
            self._connection.commit()
        except BaseException:
            self._connection.rollback()
            raise
        finally:
            cursor.close()


def open_store(options):
    if options.postgres:
        import psycopg  # pip install "psycopg[binary]"

        return Store(psycopg.connect(options.postgres), "%s")
    return Store(sqlite3.connect(options.sqlite, timeout=10), "?")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", required=True, help="a different name for every worker")
    parser.add_argument("--servers", default="http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003")
    parser.add_argument("--sqlite", default="reports.db", help="file for the results")
    parser.add_argument("--postgres", help="connection string, to use PostgreSQL instead")
    parser.add_argument("--reports", type=int, default=0, help="stop after writing this many (default: never)")
    options = parser.parse_args()

    store = open_store(options)
    try:
        store.prepare("report")
    except Exception:  # two workers created the tables at the same moment
        store.prepare("report")
    lease = Lease(Client(options.servers.split(",")), "report", options.name)
    written = 0
    try:
        while not options.reports or written < options.reports:
            if lease.hold():
                try:
                    number = store.write_report("report", options.name, lease.token)
                    written += 1
                    print(f"{options.name}: wrote report {number} with token {lease.token}", flush=True)
                except TooLate as err:
                    print(f"{options.name}: {err}, so nothing was written", flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        lease.release()


if __name__ == "__main__":
    main()
