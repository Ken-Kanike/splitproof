"""A small client for Splitproof, for Python 3.9 and later.

It needs nothing outside the standard library, so you can copy this one file
into your project.

    from splitproof import Client

    db = Client(["http://127.0.0.1:8001", "http://127.0.0.1:8002", "http://127.0.0.1:8003"])
    db.put("city", "Mumbai")
    db.get("city")                          # "Mumbai", or None if there is no such key
    db.cas("city", "Mumbai", "Pune")        # (True, None), or (False, what it holds)
    db.cas("new-key", None, "first")        # only if the key does not exist yet
    db.delete("city")

A write ends in one of three ways. It returns, and then a majority of the
servers has it on disk. It raises Refused, and then nothing happened. Or it
raises Unknown, and then the write may have happened: read before you go on.
"""

import http.client
import itertools
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request


class Refused(Exception):
    """The operation did not happen and never will."""


class Unknown(Exception):
    """The write may have happened, or may still happen."""


class Client:
    """Does one operation at a time. Threads can share it, but they take turns."""

    def __init__(self, servers, timeout=10.0, attempt=2.0):
        """timeout is how long to try one operation, attempt how long to wait
        for one answer before asking another server."""
        if not servers:
            raise ValueError("give the URL of at least one server")
        self._others = itertools.cycle([s.rstrip("/") for s in servers])
        self._target = next(self._others)
        self._timeout, self._attempt = timeout, attempt
        self._session, self._seq = None, 0
        self._lock = threading.Lock()
        # The servers are on your own network, so a proxy for the web is no help.
        self._web = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def get(self, key):
        """Returns the newest confirmed value, or None if the key does not exist."""
        with self._lock:
            status, answer = self._ask("GET", self._path("kv", key), None, None, self._deadline())
            return None if status == 404 else answer["value"]

    def put(self, key, value):
        self._write("PUT", self._path("kv", key), {"value": value})

    def delete(self, key):
        self._write("DELETE", self._path("kv", key), None)

    def cas(self, key, expect, value):
        """Sets a key only if it holds what is expected, where None means that it
        must not exist. Returns (True, None), or (False, what it holds)."""
        answer = self._write("POST", self._path("cas", key), {"expect": expect, "value": value})
        return answer["swapped"], answer.get("current")

    @staticmethod
    def _path(kind, key):
        return f"/v1/{kind}/{urllib.parse.quote(key, safe='')}"

    def _deadline(self):
        return time.monotonic() + self._timeout

    def _write(self, method, path, body):
        # Writes go out in a session, with a number. That makes it safe to send
        # one again: the servers carry it out once and repeat their answer.
        with self._lock:
            deadline = self._deadline()
            while True:
                if self._session is None:
                    _, answer = self._ask("POST", "/v1/session", None, None, deadline)
                    self._session, self._seq = answer["session"], 0
                self._seq += 1
                headers = {"Splitproof-Session": str(self._session), "Splitproof-Seq": str(self._seq)}
                try:
                    return self._ask(method, path, body, headers, deadline)[1]
                except _SessionExpired:
                    self._session = None  # nothing was sent before, so start over

    def _ask(self, method, path, body, headers, deadline):
        """Asks one server after the other until there is a definite answer."""
        sent = False  # whether an earlier attempt may have reached the leader
        problem = "no server was asked"
        write = headers is not None
        while time.monotonic() < deadline:
            try:
                status, answer = self._send(method, path, body, headers, deadline)
            except (OSError, http.client.HTTPException, ValueError) as err:
                sent, problem = True, f"{self._target}: {err}"
                self._target = next(self._others)
                time.sleep(0.05)
                continue
            code = answer.get("error")
            if code is None or code == "not_found":
                return status, answer
            problem = f"{code}: {answer.get('message')}"
            if code == "not_leader":
                self._target = (answer.get("leader") or {}).get("url") or next(self._others)
                continue
            if code == "session_expired":
                self._session = None
                if sent:
                    raise Unknown(problem)
                raise _SessionExpired
            if code == "superseded":
                raise Unknown(problem)
            if status < 500:
                raise Refused(problem)
            # There is an election, or the answer took too long.
            sent = sent or answer.get("applied") == "unknown"
            if status != 504:
                self._target = next(self._others)
            time.sleep(0.05)
        if write and sent:
            raise Unknown(f"time ran out; last problem: {problem}")
        raise Refused(f"time ran out; last problem: {problem}")

    def _send(self, method, path, body, headers, deadline):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self._target + path, data=data, method=method, headers=headers or {})
        wait = max(0.05, min(self._attempt, deadline - time.monotonic()))
        try:
            with self._web.open(request, timeout=wait) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as err:  # any status from 400 up
            with err:
                return err.code, json.load(err)


class _SessionExpired(Exception):
    pass
