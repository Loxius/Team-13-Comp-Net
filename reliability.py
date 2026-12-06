# Packet numbering, duplicate/missing detection, reconnect recovery and bounded queues 
# (project task #4) 
# Laila Hunt

import threading
import time
from collections import deque, namedtuple

Result = namedtuple("Result", "status deliver")  # deliver = [(seq, payload)]


class BoundedQueue:
    # FIFO with a hard size limit. policy: 'drop_oldest' | 'drop_newest'.

    def __init__(self, maxlen, policy="drop_oldest", name="queue", logger=None):
        if maxlen < 1:
            raise ValueError("maxlen must be >= 1")
        if policy not in ("drop_oldest", "drop_newest"):
            raise ValueError("bad policy")
        self.maxlen, self.policy, self.name = maxlen, policy, name
        self.logger, self.drops = logger, 0
        self._q, self._lock = deque(), threading.Lock()

    def put(self, item):
        # Store item. Returns the dropped item (or None if nothing dropped).
        dropped = None
        with self._lock:
            if len(self._q) >= self.maxlen:
                if self.policy == "drop_oldest":
                    dropped = self._q.popleft()
                    self._q.append(item)
                else:
                    dropped = item
                self.drops += 1
                if self.logger:
                    self.logger.log("QUEUE_DROP", queue=self.name,
                                    policy=self.policy, depth=len(self._q),
                                    limit=self.maxlen)
            else:
                self._q.append(item)
        return dropped

    def get(self):
        with self._lock:
            return self._q.popleft() if self._q else None

    def __len__(self):
        return len(self._q)


class ReceiverTracker:
    # Per-publisher receive state. Seq numbers start at 1.

    # max_reorder = how many out-of-order packets to hold while waiting for a
    # gap to fill. 0 = best-effort (deliver immediately, skip gaps).

    def __init__(self, publisher_id, max_reorder=64, max_lost_memory=1024,
                 start_expected=1, logger=None):
        self.pub, self.max_reorder = publisher_id, max_reorder
        self.max_lost_memory, self.logger = max_lost_memory, logger
        self.expected = start_expected
        self.buffer, self.lost = {}, set()
        self.stats = dict(delivered=0, duplicates=0, late=0, lost=0)

    def _log(self, ev, **f):
        if self.logger:
            self.logger.log(ev, publisher=self.pub, **f)

    def last_in_order(self):
        #Cumulative ack value; also sent back to a publisher on reconnect.
        return self.expected - 1

    def _drain(self):
        out = []
        while self.expected in self.buffer:
            out.append((self.expected, self.buffer.pop(self.expected)))
            self.expected += 1
        return out

    def _skip_gap(self):
        lowest = min(self.buffer)
        gap = range(self.expected, lowest)
        self.lost.update(gap)
        self.stats["lost"] += len(gap)
        while len(self.lost) > self.max_lost_memory:
            self.lost.discard(min(self.lost))
        self._log("GAP_SKIPPED", first=gap.start, last=gap.stop - 1,
                  count=len(gap))
        self.expected = lowest
        return self._drain()

    def on_packet(self, seq, payload):
        if seq in self.lost:                       # arrived after we gave up
            self.lost.discard(seq)
            self.stats["late"] += 1
            self._log("LATE", seq=seq)
            return Result("late", [(seq, payload)])
        if seq < self.expected or seq in self.buffer:
            self.stats["duplicates"] += 1
            self._log("DUPLICATE", seq=seq)
            return Result("duplicate", [])
        if seq == self.expected:
            out = [(seq, payload)]
            self.expected += 1
            out += self._drain()
            self.stats["delivered"] += len(out)
            return Result("delivered", out)
        # seq > expected: a gap exists
        self.buffer[seq] = payload
        self._log("MISSING", first=self.expected, last=seq - 1)
        out = []
        while len(self.buffer) > self.max_reorder:
            out += self._skip_gap()
        self.stats["delivered"] += len(out)
        return Result("gap_skipped" if out else "buffered", out)


class _Pending:
    __slots__ = ("payload", "first_sent", "last_sent", "retries")

    def __init__(self, payload, now):
        self.payload, self.first_sent, self.last_sent, self.retries = \
            payload, now, now, 0


class SenderTracker:
    # Reliable-mode sender state: window, ack timeout, retry limit,
    # optional exponential backoff, and resend-after-reconnect.

    def __init__(self, window=32, timeout=0.5, max_retries=5, backoff=False,
                 start_seq=1, logger=None):
        self.window, self.timeout = window, timeout
        self.max_retries, self.backoff, self.logger = max_retries, backoff, logger
        self.next_seq, self.unacked = start_seq, {}
        self.stats = dict(sent=0, acked=0, retries=0, gave_up=0)

    def _log(self, ev, **f):
        if self.logger:
            self.logger.log(ev, **f)

    def can_send(self):
        return len(self.unacked) < self.window

    def send(self, payload, now=None):
        # Assign a seq number. Returns None when the window is full (caller
        # should park the payload in a BoundedQueue instead). 
        now = time.monotonic() if now is None else now
        if not self.can_send():
            return None
        seq = self.next_seq
        self.next_seq += 1
        self.unacked[seq] = _Pending(payload, now)
        self.stats["sent"] += 1
        self._log("PUBLISH_SENT", seq=seq)
        return seq

    def on_ack(self, seq, now=None):
        now = time.monotonic() if now is None else now
        p = self.unacked.pop(seq, None)
        if p is None:
            return None                      # duplicate/unknown ack
        rtt_ms = (now - p.first_sent) * 1000
        self.stats["acked"] += 1
        self._log("ACK", seq=seq, rtt_ms=round(rtt_ms, 3), retries=p.retries)
        return rtt_ms

    def on_cumulative_ack(self, upto, now=None):
        for s in [s for s in self.unacked if s <= upto]:
            self.on_ack(s, now)

    def due(self, now=None):
        # Returns (to_resend, gave_up) as lists of (seq, payload).
        now = time.monotonic() if now is None else now
        resend, failed = [], []
        for seq in sorted(self.unacked):
            p = self.unacked[seq]
            wait = self.timeout * (2 ** p.retries if self.backoff else 1)
            if now - p.last_sent < wait:
                continue
            if p.retries >= self.max_retries:
                del self.unacked[seq]
                self.stats["gave_up"] += 1
                failed.append((seq, p.payload))
                self._log("GIVE_UP", seq=seq, retries=p.retries)
            else:
                p.retries += 1
                p.last_sent = now
                self.stats["retries"] += 1
                resend.append((seq, p.payload))
                self._log("RETRY", seq=seq, attempt=p.retries)
        return resend, failed

    def on_reconnect(self, server_last_seq, now=None, downtime_ms=None):
        # Server says it has everything up to server_last_seq. Forget those,
        # return everything else to resend immediately.
        now = time.monotonic() if now is None else now
        self.on_cumulative_ack(server_last_seq, now)
        resend = []
        for seq in sorted(self.unacked):
            self.unacked[seq].last_sent = now
            self.stats["retries"] += 1
            resend.append((seq, self.unacked[seq].payload))
        f = dict(resume_from=server_last_seq + 1, resent=len(resend))
        if downtime_ms is not None:
            f["downtime_ms"] = downtime_ms
        self._log("RECONNECT", **f)
        return resend