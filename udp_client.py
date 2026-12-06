import socket

def send_best_effort(sock, msg, addr):
    sock.sendto(msg, addr)

def send_with_retry(sock, msg, addr, max_retries=3, timeout=1.0):
    sock.settimeout(timeout)
    for attempt in range(1, max_retries + 1):
        sock.sendto(msg, addr)
        try:
            data, _ = sock.recvfrom(1024)
            return data
        except (socket.timeout, ConnectionResetError):
            print(f"attempt {attempt} timed out, retrying...")
    return None

if __name__ == "__main__":
    c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    addr = ("127.0.0.1", 9001)

    send_best_effort(c, b"hello", addr)
    print("best effort: sent")

    ack = send_with_retry(c, b"hello", addr)
    print("retry mode:", ack)
    c.close()