import socket
from tcp_framing import send_msg, recv_msg

c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
c.connect(("127.0.0.1", 9000))

for i in range(3):
    send_msg(c, b"hello")
    print("reply:", recv_msg(c))

c.close()