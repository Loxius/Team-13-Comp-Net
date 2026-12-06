import json, os, sys, tempfile, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from reliability import BoundedQueue, ReceiverTracker, SenderTracker
from eventlog import EventLogger, summarize


class TestReceiver(unittest.TestCase):
    def test_in_order(self):
        r = ReceiverTracker("s1")
        for i in (1, 2, 3):
            self.assertEqual(r.on_packet(i, i).status, "delivered")
        self.assertEqual(r.last_in_order(), 3)

    def test_duplicate_detected(self):
        r = ReceiverTracker("s1")
        r.on_packet(1, "a")
        res = r.on_packet(1, "a")
        self.assertEqual(res.status, "duplicate")
        self.assertEqual(res.deliver, [])
        self.assertEqual(r.stats["duplicates"], 1)

    def test_reorder_released_in_order(self):
        r = ReceiverTracker("s1")
        self.assertEqual(r.on_packet(2, "b").status, "buffered")
        res = r.on_packet(1, "a")
        self.assertEqual([s for s, _ in res.deliver], [1, 2])

    def test_reorder_buffer_is_bounded(self):
        r = ReceiverTracker("s1", max_reorder=3)
        for s in range(2, 10):
            r.on_packet(s, s)
        self.assertLessEqual(len(r.buffer), 3)
        self.assertGreaterEqual(r.stats["lost"], 1)

    def test_best_effort_skips_gap_then_late(self):
        r = ReceiverTracker("s1", max_reorder=0)
        self.assertEqual(r.on_packet(1, "a").status, "delivered")
        res = r.on_packet(3, "c")
        self.assertEqual(res.status, "gap_skipped")
        self.assertEqual(r.stats["lost"], 1)
        self.assertEqual(r.on_packet(2, "b").status, "late")


class TestQueue(unittest.TestCase):
    def test_drop_oldest(self):
        q = BoundedQueue(2)
        q.put(1); q.put(2)
        self.assertEqual(q.put(3), 1)
        self.assertEqual((q.get(), q.get()), (2, 3))
        self.assertEqual(q.drops, 1)

    def test_drop_newest(self):
        q = BoundedQueue(2, policy="drop_newest")
        q.put(1); q.put(2)
        self.assertEqual(q.put(3), 3)
        self.assertEqual(len(q), 2)

    def test_never_exceeds_limit(self):
        q = BoundedQueue(5)
        for i in range(1000):
            q.put(i)
        self.assertEqual(len(q), 5)


class TestSender(unittest.TestCase):
    def test_window_full_returns_none(self):
        s = SenderTracker(window=2)
        self.assertEqual(s.send("a", 0), 1)
        self.assertEqual(s.send("b", 0), 2)
        self.assertIsNone(s.send("c", 0))

    def test_retry_then_give_up(self):
        s = SenderTracker(timeout=1, max_retries=2)
        s.send("a", 0)
        self.assertEqual(len(s.due(1.0)[0]), 1)
        self.assertEqual(len(s.due(2.0)[0]), 1)
        _, failed = s.due(3.0)
        self.assertEqual(failed, [(1, "a")])
        self.assertEqual(s.stats["retries"], 2)

    def test_ack_stops_retries(self):
        s = SenderTracker(timeout=1)
        s.send("a", 0)
        self.assertAlmostEqual(s.on_ack(1, 0.2), 200)
        self.assertEqual(s.due(5.0), ([], []))

    def test_backoff_waits_longer(self):
        s = SenderTracker(timeout=1, backoff=True)
        s.send("a", 0)
        s.due(1.0)                       # retry 1, next wait = 2s
        self.assertEqual(s.due(2.5)[0], [])
        self.assertEqual(len(s.due(3.0)[0]), 1)

    def test_reconnect_resends_only_unconfirmed(self):
        s = SenderTracker()
        for p in "abcd":
            s.send(p, 0)
        resend = s.on_reconnect(server_last_seq=2, now=10)
        self.assertEqual([q for q, _ in resend], [3, 4])


class TestLogging(unittest.TestCase):
    def test_redaction_and_summary(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.jsonl")
            lg = EventLogger("broker", p)
            lg.log("DELIVER", seq=1, delay_ms=10)
            lg.log("DELIVER", seq=2, delay_ms=30)
            lg.log("SEC_REJECT", reason="replay", token="abc123")
            lg.log("QUEUE_DROP", queue="sub1")
            lg.close()
            raw = open(p).read()
            self.assertNotIn("abc123", raw)
            s = summarize(p)
            self.assertEqual(s["counts"]["DELIVER"], 2)
            self.assertEqual(s["delay_ms"]["mean"], 20)
            self.assertEqual(s["security_rejects_by_reason"], {"replay": 1})

    def test_unknown_event_rejected(self):
        with self.assertRaises(ValueError):
            EventLogger("x").log("BOGUS")


if __name__ == "__main__":
    unittest.main()
