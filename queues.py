from collections import deque
from logger import log_event

MAX_QUEUE = 3          # small on purpose so it's easy to test
queues = {}            # sub_id -> waiting readings

def enqueue(sub_id, message):
    q = queues.setdefault(sub_id, deque())
    dropped = None
    if len(q) >= MAX_QUEUE:
        dropped = q.popleft()                  # throw away the oldest
        text = dropped.decode() if isinstance(dropped, bytes) else str(dropped)
        log_event("queue_drop", sub_id, detail="|".join(text.split("|")[:5]))
    q.append(message)
    return dropped

def dequeue(sub_id):
    q = queues.get(sub_id)
    return q.popleft() if q else None

# quick test (only runs with: python queues.py)
if __name__ == "__main__":
    for i in range(1, 6):
        d = enqueue("subA", f"r{i}")
        print(f"queued r{i} -> dropped: {d}")
    print("queue now:", list(queues["subA"]))