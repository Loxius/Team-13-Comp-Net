# Structured JSON-lines event logger 
# (project task #6)
#Laila Hunt

# One JSON object per line so graph scripts can parse logs without regexes.
# Secrets are redacted by key name before anything is written.

import json, sys, threading, time

EVENTS = {
    "JOIN", "LEAVE", "PUBLISH_SENT", "DELIVER", "ACK", "RETRY", "GIVE_UP",
    "DUPLICATE", "MISSING", "LATE", "GAP_SKIPPED", "QUEUE_DROP", "RECONNECT",
    "SEC_ACCEPT", "SEC_REJECT", "NETWORK_CHANGE", "ERROR",
}
REDACT = {"key", "secret", "token", "password", "signature", "hmac", "mac",
          "private_key", "psk"}


class EventLogger:
    def __init__(self, component, path=None, echo=False):
        self.component = component
        self.echo = echo
        self._lock = threading.Lock()
        self._fh = open(path, "a", buffering=1) if path else None

    def log(self, event, **fields):
        if event not in EVENTS:
            raise ValueError(f"unknown event type: {event}")
        rec = {"ts": round(time.time(), 6), "component": self.component,
               "event": event}
        for k, v in fields.items():
            rec[k] = "[redacted]" if k.lower() in REDACT else v
        line = json.dumps(rec, default=str, sort_keys=True)
        with self._lock:
            if self._fh:
                self._fh.write(line + "\n")
            if self.echo:
                print(line, file=sys.stderr)
        return rec

    def close(self):
        if self._fh:
            self._fh.close()


def _pct(sorted_vals, p):
    if not sorted_vals:
        return None
    i = min(len(sorted_vals) - 1, int(round(p / 100 * (len(sorted_vals) - 1))))
    return sorted_vals[i]


def summarize(*paths):
    # Aggregate one or more .jsonl logs into the metrics the report needs.
    counts, delays = {}, []
    drops, rejects, downtimes = {}, {}, []
    for path in paths:
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                r = json.loads(line)
                ev = r["event"]
                counts[ev] = counts.get(ev, 0) + 1
                if ev == "DELIVER" and "delay_ms" in r:
                    delays.append(float(r["delay_ms"]))
                elif ev == "QUEUE_DROP":
                    q = r.get("queue", "?")
                    drops[q] = drops.get(q, 0) + 1
                elif ev == "SEC_REJECT":
                    why = r.get("reason", "?")
                    rejects[why] = rejects.get(why, 0) + 1
                elif ev == "RECONNECT" and "downtime_ms" in r:
                    downtimes.append(float(r["downtime_ms"]))
    delays.sort()
    return {
        "counts": counts,
        "delay_ms": {
            "n": len(delays),
            "mean": sum(delays) / len(delays) if delays else None,
            "p50": _pct(delays, 50), "p95": _pct(delays, 95),
            "max": delays[-1] if delays else None,
        },
        "queue_drops_by_queue": drops,
        "security_rejects_by_reason": rejects,
        "reconnect_downtime_ms": downtimes,
    }


if __name__ == "__main__":
    print(json.dumps(summarize(*sys.argv[1:]), indent=2))