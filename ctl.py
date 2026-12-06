import socket, sys

c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
c.sendto(f"CTL|{sys.argv[1]}|{sys.argv[2]}".encode(), ("127.0.0.1", 9100))