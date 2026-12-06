import socket, sys

sub_id = sys.argv[1] if len(sys.argv) > 1 else "subA"
label = sys.argv[2] if len(sys.argv) > 2 else "temperature"

c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
c.sendto(f"SUB|{sub_id}|{label}".encode(), ("127.0.0.1", 9100))
print(c.recvfrom(1024)[0])

while True:
    print(f"[{sub_id}] reading:", c.recvfrom(1024)[0])