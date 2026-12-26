"""AWS Glue, losing the answer to a change.

usage: python3 -I glue_proxy.py PORT GLUE_PORT

It listens on 127.0.0.1, on a free port if PORT is 0, and prints the port. Requests go on
to a local Glue, such as moto's, at GLUE_PORT. Unlike moto it refuses a change to a version
of a table that is not the last one, as AWS does. GET /fault/MODE sets what happens to
changes of a table from then on:

  ok        they are made, and answered
  500       the next one is made, and that is the answer
  drop      the next one is made, and the connection closes without an answer
  lost      every one is answered with 500, and never made
  busy      every one is refused, because somebody else changed the table
"""

import http.client
import http.server
import json
import socketserver
import sys

glue = int(sys.argv[2])
state = {"mode": "ok"}


class Proxy(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def forward(self, body, operation):
        skip = ("host", "content-length", "connection", "x-amz-target")
        headers = {k: v for k, v in self.headers.items() if k.lower() not in skip}
        connection = http.client.HTTPConnection("127.0.0.1", glue)
        connection.request("POST", self.path, body, {**headers, "X-Amz-Target": operation})
        response = connection.getresponse()
        return response.status, response.read()

    def answer(self, status, data):
        self.send_response(status)
        self.send_header("Content-Type", "application/x-amz-json-1.1")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        state["mode"] = self.path.split("/")[-1]
        self.answer(200, b"{}")

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        operation, mode = self.headers["X-Amz-Target"], state["mode"]
        if operation != "AWSGlue.UpdateTable":
            return self.answer(*self.forward(body, operation))
        if mode == "lost":
            return self.answer(500, b'{"__type": "InternalServiceException"}')
        request = json.loads(body)
        table = {"DatabaseName": request["DatabaseName"], "Name": request["TableInput"]["Name"]}
        found = self.forward(json.dumps(table).encode(), "AWSGlue.GetTable")[1]
        last = json.loads(found)["Table"]["VersionId"]
        if mode == "busy" or request.get("VersionId") not in (None, last):
            return self.answer(400, b'{"__type": "ConcurrentModificationException"}')
        done = self.forward(body, operation)
        if mode == "ok":
            return self.answer(*done)
        state["mode"] = "ok"
        if mode == "drop":
            self.close_connection = True
            return self.connection.close()
        self.answer(500, b'{"__type": "InternalServiceException"}')


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


server = Server(("127.0.0.1", int(sys.argv[1])), Proxy)
print(server.server_port, flush=True)
server.serve_forever()
