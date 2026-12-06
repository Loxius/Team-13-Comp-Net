import hmac, hashlib

KEYS = {"temp1": b"key-for-temp1", "hum1": b"key-for-hum1"}
ALLOWED_LABELS = {"temp1": {"temperature"}, "hum1": {"humidity"}}
last_seq = {}   # newest counter accepted from each sensor

def make_tag(key, body):
    return hmac.new(key, body.encode(), hashlib.sha256).hexdigest()

def make_message(sensor_id, label, seq, payload):
    body = f"{sensor_id}|{label}|{seq}|{payload}"
    return (body + "|" + make_tag(KEYS[sensor_id], body)).encode()

def verify_message(raw):
    try:
        body, tag = raw.decode().rsplit("|", 1)
        sensor_id, label, seq, payload = body.split("|", 3)
        seq = int(seq)
    except ValueError:
        return False, "malformed message"

    if sensor_id not in KEYS:
        return False, "unknown sensor"
    if not hmac.compare_digest(tag, make_tag(KEYS[sensor_id], body)):
        return False, "bad tag (wrong key or message changed)"
    if label not in ALLOWED_LABELS[sensor_id]:
        return False, "label not allowed for this sensor"
    if seq <= last_seq.get(sensor_id, 0):
        return False, "replay (counter already seen)"

    last_seq[sensor_id] = seq
    return True, "ok"