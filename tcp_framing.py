import struct

def recv_exact(conn, n):
    buf = b""
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            return None          # other side closed
        buf += chunk
    return buf

def send_msg(conn, msg):
    conn.sendall(struct.pack("!I", len(msg)) + msg)   # 4-byte length, then data

def recv_msg(conn):
    header = recv_exact(conn, 4)
    if header is None:
        return None
    (length,) = struct.unpack("!I", header)
    return recv_exact(conn, length)