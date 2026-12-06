last_seen = {}   # sensor_id -> highest counter so far
seen = {}        # sensor_id -> set of counters received

def check_packet(sensor_id, counter):
    seen.setdefault(sensor_id, set())
    if counter in seen[sensor_id]:
        return "duplicate"
    expected = last_seen.get(sensor_id, 0) + 1
    seen[sensor_id].add(counter)
    if counter > expected:
        last_seen[sensor_id] = counter
        return f"gap: missing {expected} to {counter - 1}"
    if counter < expected:
        return "late (arrived out of order)"
    last_seen[sensor_id] = counter
    return "ok"

# quick test (only runs with: python tracker.py)
if __name__ == "__main__":
    for n in [1, 2, 2, 5, 3, 6]:
        print(n, "->", check_packet("temp1", n))