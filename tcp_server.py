import socket
from tcp_framing import send_msg, recv_msg

s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", 9000))
s.listen()
conn, addr = s.accept()

while True:
    msg = recv_msg(conn)
    if msg is None:
        break
    print("got:", msg)
    send_msg(conn, b"ACK")

conn.close()
s.close()