"""A connection that is slow to upload.

usage: python3 -I slow_proxy.py PORT TARGET_PORT BYTES_PER_SECOND

It listens on 127.0.0.1, on a free port if PORT is 0, and prints the port. What it is
sent goes on to TARGET_PORT of this computer at that rate, for all connections together,
and answers come back at once.
"""

import socket
import sys
import threading
import time

target, rate = int(sys.argv[2]), float(sys.argv[3])
lock, due = threading.Lock(), [0.0]


def pump(source, sink, slow):
    try:
        while True:
            data = source.recv(65536)
            if not data:
                break
            if slow:
                with lock:
                    due[0] = max(due[0], time.time()) + len(data) / rate
                    wait = due[0] - time.time()
                time.sleep(max(wait, 0))
            sink.sendall(data)
    except OSError:
        pass
    for end in (source, sink):
        try:
            end.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


listener = socket.create_server(("127.0.0.1", int(sys.argv[1])))
# Small, so that the sender feels how slow it is. Accepted connections inherit it.
listener.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
print(listener.getsockname()[1], flush=True)
while True:
    client = listener.accept()[0]
    server = socket.create_connection(("127.0.0.1", target))
    threading.Thread(target=pump, args=(client, server, True), daemon=True).start()
    threading.Thread(target=pump, args=(server, client, False), daemon=True).start()
