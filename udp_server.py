# udp_server.py
import socket

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.1", 9001))

count = 0
while True:                          # keep running so it can see the retry
    data, addr = s.recvfrom(1024)
    count += 1
    print(f"got (#{count}):", data)
    if count == 1:
        print("pretending the reply got lost (not sending)")
        continue                     # skip the reply on purpose
    s.sendto(data, addr)