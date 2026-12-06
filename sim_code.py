# Socket-free simulation: lossy/duplicating/delaying link between one
# SenderTracker and one ReceiverTracker, driven by a virtual clock.
# Shows tasks #4 + #6 working together and writes results/sim_<loss>.jsonl.
# Run:  python3 sim_demo.py            (deterministic, seed fixed)

import heapq, json, random, sys
from eventlog import EventLogger, summarize
from reliability import SenderTracker, ReceiverTracker, BoundedQueue

CONDITIONS = {  # from the project guide: one-way delay ms, loss
    "fast": (2, 0.001), "wifi": (15, 0.01), "cellular": (60, 0.015)}


def run(name, n=500, seed=1, dup=0.01, mode="reliable", max_retries=8):
    delay_ms, loss = CONDITIONS[name]
    rng = random.Random(seed)
    path = f"results/sim_{name}_{mode}.jsonl"
    open(path, "w").close()
    lg = EventLogger("sim", path)
    snd = SenderTracker(window=32, timeout=4 * delay_ms / 1000 + 0.05,
                        max_retries=max_retries if mode == "reliable" else 0,
                        logger=lg)
    rcv = ReceiverTracker("sensor1", max_reorder=64 if mode == "reliable" else 0,
                          logger=lg)
    backlog = BoundedQueue(100, "drop_oldest", "publisher_backlog", lg)
    events, t, sent_at, got = [], 0.0, {}, set()
    wire = lambda kind, seq, p: [heapq.heappush(events, (t + delay_ms / 1000 +
            rng.random() * 0.002, kind, seq, p)) for _ in range(
            2 if rng.random() < dup else 1)] if rng.random() >= loss else None
    produced = 0
    while t < 120 and (produced < n or snd.unacked or len(backlog) or events):
        if produced < n:                       # sensor produces 1 msg / 10 ms
            backlog.put(produced); produced += 1
        while len(backlog) and snd.can_send():
            payload = backlog.get()
            seq = snd.send(payload, t)
            sent_at[seq] = t
            if mode == "besteffort":           # no acks wanted
                snd.unacked.pop(seq)
            wire("data", seq, payload)
        resend, _ = snd.due(t)
        for seq, p in resend:
            wire("data", seq, p)
        while events and events[0][0] <= t:
            _, kind, seq, p = heapq.heappop(events)
            if kind == "data":
                res = rcv.on_packet(seq, p)
                for s, _ in res.deliver:
                    got.add(s)
                    lg.log("DELIVER", seq=s,
                           delay_ms=round((t - sent_at[s]) * 1000, 3))
                if mode == "reliable":
                    wire("ack", seq, None)
            else:
                snd.on_ack(seq, t)
        t += 0.01
    lg.close()
    s = summarize(path)
    return dict(condition=name, mode=mode, sent=n, delivered=len(got),
                missing=n - len(got), duplicates=rcv.stats["duplicates"],
                retries=snd.stats["retries"], gave_up=snd.stats["gave_up"],
                queue_drops=backlog.drops, delay_ms=s["delay_ms"])


if __name__ == "__main__":
    for c in CONDITIONS:
        for m in ("besteffort", "reliable"):
            r = run(c, mode=m)
            d = r.pop("delay_ms")
            print(json.dumps(r), f"mean_delay={d['mean']:.1f}ms p95={d['p95']:.1f}ms")
