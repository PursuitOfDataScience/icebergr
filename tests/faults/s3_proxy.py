"""S3 that looks at who asks, and when.

usage: python3 -I s3_proxy.py PORT S3_PORT [DELAY]

It listens on 127.0.0.1, on a free port if PORT is 0, and prints the port. A request goes on
to a local S3, such as moto's, at S3_PORT, if it is signed with a key that rest_catalog.py
hands out and that is still good. It is called until-<milliseconds since 1970>. After that
it is refused as S3 does. Each answer to a GET takes DELAY seconds. GET /keys says which
keys have been used.
"""

import http.client
import http.server
import re
import socketserver
import sys
import time

s3 = int(sys.argv[2])
delay = float(sys.argv[3]) if len(sys.argv) > 3 else 0
used = set()

REFUSAL = """<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>%s</Code><Message>%s</Message></Error>"""


class Proxy(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self, status, data, headers=()):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        if not any(name.lower() == "content-length" for name, _ in headers):
            self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def refuse(self, status, code, message):
        self.answer(status, (REFUSAL % (code, message)).encode(), [("Content-Type", "application/xml")])

    def forward(self):
        body = self.rfile.read(int(self.headers["Content-Length"] or 0))
        if self.path == "/keys":
            return self.answer(200, "\n".join(sorted(used)).encode())
        key = re.search(r"Credential=until-(\d+)/", self.headers["Authorization"] or "")
        if not key or self.headers["x-amz-security-token"] != "token-" + key.group(1):
            return self.refuse(403, "AccessDenied", "Access Denied")
        if time.time() * 1000 > int(key.group(1)):
            return self.refuse(400, "ExpiredToken", "The provided token has expired.")
        used.add(key.group(1))
        if self.command == "GET":
            time.sleep(delay)
        connection = http.client.HTTPConnection("127.0.0.1", s3)
        headers = {k: v for k, v in self.headers.items() if k.lower() != "connection"}
        connection.request(self.command, self.path, body, headers)
        response = connection.getresponse()
        data = response.read()
        skip = ("connection", "transfer-encoding", "date", "server")
        self.answer(response.status, data, [h for h in response.getheaders() if h[0].lower() not in skip])

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


server = Server(("127.0.0.1", int(sys.argv[1])), Proxy)
print(server.server_port, flush=True)
server.serve_forever()
