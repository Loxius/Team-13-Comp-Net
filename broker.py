import socket
from security import verify_message, last_seq
from tracker import check_packet
from logger import log_event
from queues import enqueue, dequeue

subscriptions = {}
contact = {}
offline = set()           # subscribers we pretend are unreachable
drop_next_ack = False     # set True to test a lost ACK again

def handle_sub(sub_id, label, address):
    subs = subscriptions.setdefault(label, [])
    if sub_id not in subs:
        subs.append(sub_id)
    contact[sub_id] = address

def flush(sub_id):
    while True:
        msg = dequeue(sub_id)
        if msg is None:
            break
        s.sendto(msg, contact[sub_id])

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.1", 9100))
print("broker running on port 9100")

while True:
    data, addr = s.recvfrom(1024)

    if data.startswith(b"PUB|"):
        signed = data[4:]
        ok, reason = verify_message(signed)
        if ok:
            sensor_id, label, counter, payload, tag = signed.decode().split("|", 4)
            status = check_packet(sensor_id, int(counter))
            for sub_id in subscriptions.get(label, []):
                enqueue(sub_id, data)
                if sub_id not in offline:
                    flush(sub_id)
            log_event("delivered", sensor_id, counter, status)
            print("accepted:", sensor_id, label, counter, "-", status)
            if drop_next_ack:
                drop_next_ack = False
                print("dropping ACK on purpose (test)")
                log_event("ack_dropped_test", sensor_id, counter)
            else:
                s.sendto(f"ACK|{counter}".encode(), addr)
        elif reason.startswith("replay"):
            sensor_id, label, counter = signed.decode().split("|")[:3]
            if int(counter) == last_seq.get(sensor_id):
                s.sendto(f"ACK|{counter}".encode(), addr)
                log_event("retry_reack", sensor_id, counter)
                print("re-ACK (not forwarded again):", sensor_id, counter)
            else:
                s.sendto(f"ERR|{reason}".encode(), addr)
                log_event("rejected", sensor_id, counter, reason)
                print("REJECTED:", reason)
        else:
            s.sendto(f"ERR|{reason}".encode(), addr)
            log_event("rejected", detail=reason)
            print("REJECTED:", reason)

    elif data.startswith(b"SUB|"):
        parts = data.decode().split("|")
        if len(parts) == 3:
            handle_sub(parts[1], parts[2], addr)
            s.sendto(b"ACK|0", addr)
            log_event("subscribed", parts[1], detail=parts[2])

    elif data.startswith(b"CTL|"):                 # TEST ONLY
        _, action, sub_id = data.decode().split("|")
        if action == "offline":
            offline.add(sub_id)
            log_event("sub_offline", sub_id)
            print(sub_id, "is now OFFLINE")
        elif action == "online":
            offline.discard(sub_id)
            log_event("sub_online", sub_id)
            print(sub_id, "is back ONLINE, sending queued readings")
            flush(sub_id)

    else:
        s.sendto(b"ERR|bad message", addr)