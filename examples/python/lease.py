"""Chooses one worker out of many, and gives it a number that proves its turn.

Splitproof has no locks that expire by themselves. This builds one from
compare-and-swap. The key holds who has the lease, a token that grows with every
new owner, and a beat that grows with every renewal. Whoever wants the lease
watches the key. If it does not change for a while, the owner is presumed gone.

Nobody compares clocks between machines. Each worker only measures, with its own
clock, how long the key has stayed the same.

A lease alone is not enough. A worker can freeze, lose the lease without knowing
it, wake up and carry on. That is what the token is for: hand it to whatever the
worker changes, and let that refuse a token older than one it has seen. See
nightly_report.py.
"""

import contextlib
import json
import time

from splitproof import Refused, Unknown


class Lease:
    def __init__(self, db, name, owner, patience=5.0):
        """patience is how long the key may stay unchanged before others take
        over. The owner has to renew several times within it."""
        self._db, self._key, self._owner, self._patience = db, f"lease/{name}", owner, patience
        self._mine = None  # the exact text in the key while this worker owns it
        self._seen, self._since = None, 0.0
        self.token = 0

    def hold(self):
        """Call this again and again, a few times within the patience. It takes,
        renews or watches the lease and returns whether this worker owns it."""
        try:
            return self._renew() if self._mine else self._try_to_take()
        except (Refused, Unknown):
            # Better to stop working than to be the second one who works. If
            # the lease was taken after all, it will run out by itself.
            self._forget()
            return False

    def release(self):
        """Lets somebody else start at once. The token stays, so it keeps growing."""
        if self._mine:
            with contextlib.suppress(Refused, Unknown):  # then it runs out by itself
                self._db.cas(self._key, self._mine, self._text(None, self.token, 0))
            self._forget()

    def _renew(self):
        old = json.loads(self._mine)
        text = self._text(self._owner, self.token, old["beat"] + 1)
        swapped, _ = self._db.cas(self._key, self._mine, text)
        if swapped:
            self._mine = text
        else:
            self._forget()
        return swapped

    def _try_to_take(self):
        now, current = time.monotonic(), self._db.get(self._key)
        if current != self._seen:
            self._seen, self._since = current, now
        held = json.loads(current) if current else {"owner": None, "token": 0}
        if held["owner"] is not None and now - self._since < self._patience:
            return False
        token = held["token"] + 1
        text = self._text(self._owner, token, 0)
        swapped, _ = self._db.cas(self._key, current, text)
        if swapped:
            self._mine, self.token = text, token
        return swapped

    def _forget(self):
        self._mine, self._seen, self._since = None, None, time.monotonic()

    @staticmethod
    def _text(owner, token, beat):
        return json.dumps({"owner": owner, "token": token, "beat": beat})
