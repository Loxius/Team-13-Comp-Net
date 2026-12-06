import socket, sys
from security import make_message
from udp_client import send_with_retry

counter = int(sys.argv[1]) if len(sys.argv) > 1 else 1
label = sys.argv[2] if len(sys.argv) > 2 else "temperature"
sensor_id = sys.argv[3] if len(sys.argv) > 3 else "temp1"

c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
msg = b"PUB|" + make_message(sensor_id, label, counter, "21.5")
result = send_with_retry(c, msg, ("127.0.0.1", 9100))
print("result:", result)