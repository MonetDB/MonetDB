

import os
import socket


def connect() -> socket.socket:
    port = int(os.environ['MAPIPORT'])
    return socket.create_connection(
        address=('localhost', port),
        timeout=1.0
    )


def drain(sock: socket.socket):
    origtimeout = sock.gettimeout()
    sock.settimeout(0.1)
    data = b''
    while True:
        try:
            new_data = sock.recv(4096)
            print(f'# draining: {new_data=}')
        except socket.timeout:
            print(f'# draining: timeout')
            break
        if not new_data:
            break
        data += new_data
    sock.settimeout(origtimeout)
    return new_data


sock = connect()
drain(sock)  # server greeting

# Promises another byte before the message ends
sock.sendall(b'\x03\x00')
# but we close our side of the socket instead
sock.shutdown(socket.SHUT_WR)

# Check what the server does.
# Remember we set a timeout on the socket
try:
    data = sock.recv(100)
except socket.timeout:
    exit("Server didn't respond to us closing the connection prematurely")

if data:
    exit(f"Server sent data after we closed the connection: {data!r}")

# no data, so the server closed its side of the connection

# Server should still be reachable
sock2 = connect()
greeting = drain(sock2)
if not greeting:
    exit("Server not responding on second connection")
