"""Tests against a real cluster. scripts/test-examples.sh starts one and runs them."""

import os
import pathlib
import subprocess
import sys
import tempfile
import time
import unittest

import nightly_report
from lease import Lease
from splitproof import Client, Refused

SERVERS = os.environ["SPLITPROOF"].split(",")
CLUSTER = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "cluster.sh"


def cluster(*command):
    return subprocess.run([CLUSTER, *command], check=True, capture_output=True, text=True).stdout


def kill_leader():
    """Kills the leader and returns its number, to start it again later."""
    return cluster("kill-leader").split()[1]


class ClientTest(unittest.TestCase):
    def test_all_operations(self):
        db = Client(SERVERS)
        for key in ["plain", "with/slash", "100% & ünïcode ?", "a b"]:
            db.put(key, "one")
            self.assertEqual(db.get(key), "one")
            self.assertEqual(db.cas(key, "one", "two"), (True, None))
            self.assertEqual(db.cas(key, "one", "three"), (False, "two"))
            db.delete(key)
            self.assertIsNone(db.get(key))
            self.assertEqual(db.cas(key, "two", "three"), (False, None))
            self.assertEqual(db.cas(key, None, "new"), (True, None))

    def test_refused(self):
        with self.assertRaises(Refused):
            Client(SERVERS).put("k" * 2000, "the key is too long")
        with self.assertRaises(Refused):
            Client(["http://127.0.0.1:1"], timeout=0.3).get("nobody is there")

    def test_counting_while_the_leader_dies(self):
        db = Client(SERVERS, timeout=30)
        db.put("counter", "0")
        for n in range(200):
            if n == 100:
                dead = kill_leader()
            # A write that ran twice would make a later swap fail.
            self.assertEqual(db.cas("counter", str(n), str(n + 1)), (True, None))
        cluster("restart", dead)
        self.assertEqual(db.get("counter"), "200")


class LeaseTest(unittest.TestCase):
    def test_one_owner_and_a_growing_token(self):
        a, b = (Lease(Client(SERVERS), "test", name, patience=0.6) for name in "ab")
        self.assertTrue(a.hold())
        first = a.token
        for _ in range(10):  # as long as a renews, b waits
            time.sleep(0.1)
            self.assertTrue(a.hold())
            self.assertFalse(b.hold())
        deadline = time.monotonic() + 10
        while not b.hold():  # now a is silent
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.05)
        self.assertGreater(b.token, first)
        self.assertFalse(a.hold(), "the old owner still believes in its lease")
        b.release()
        self.assertTrue(a.hold(), "a released lease should be free at once")
        self.assertGreater(a.token, b.token)


class ReportTest(unittest.TestCase):
    def options(self, folder):
        if os.environ.get("POSTGRES"):
            return ["--postgres", os.environ["POSTGRES"]]
        return ["--sqlite", str(pathlib.Path(folder) / "reports.db")]

    def test_an_old_token_is_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            store = self.store(folder)
            store.prepare("old-token")
            store.write_report("old-token", "new owner", 5)
            before = store.reports()
            with self.assertRaises(nightly_report.TooLate):
                store.write_report("old-token", "sleeper", 4)
            self.assertEqual(store.reports(), before)

    def store(self, folder):
        kind, value = self.options(folder)
        options = {"postgres": None, "sqlite": None, kind[2:]: value}
        return nightly_report.open_store(type("Options", (), options))

    def test_another_worker_takes_over(self):
        with tempfile.TemporaryDirectory() as folder:
            def worker(name):
                program = pathlib.Path(__file__).with_name("nightly_report.py")
                return subprocess.Popen([sys.executable, program, "--name", name, "--servers", ",".join(SERVERS), *self.options(folder)],
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

            workers = {name: worker(name) for name in ("a", "b")}
            try:
                store = self.store(folder)
                first = self.wait_for_report(store, lambda name: True)
                workers[first].kill()  # it cannot say goodbye
                second = self.wait_for_report(store, lambda name: name in workers and name != first)
                self.assertNotEqual(first, second)
            finally:
                for w in workers.values():
                    w.kill()
                    w.communicate()
            rows = [r for r in store.reports() if r[1] in workers]
            tokens = [token for _, _, token in rows]
            self.assertEqual(tokens, sorted(tokens))
            # Nobody worked in between, so each worker has one unbroken stretch.
            names = [name for _, name, _ in rows]
            self.assertEqual(names, [first] * names.count(first) + [second] * names.count(second))

    def wait_for_report(self, store, wanted):
        for _ in range(300):
            try:
                for _, name, _ in store.reports():
                    if name in ("a", "b") and wanted(name):
                        return name
            except Exception:  # the tables do not exist yet
                pass
            time.sleep(0.1)
        self.fail("no worker wrote a report within 30 seconds")


if __name__ == "__main__":
    unittest.main()
