"""A REST catalog that makes a change and then loses the answer.

usage: python3 -I rest_catalog.py PORT WAREHOUSE

It listens on 127.0.0.1, on a free port if PORT is 0, and prints the port. WAREHOUSE is
a directory, or an address like s3://bucket, where it writes no metadata files: a client
has the metadata from its answers. GET /fault/MODE sets what happens to every change to a
table from then on:

  ok                         it is made, and answered
  409once                    the next one is refused, and the rest are made
  409all                     every one is refused
  403                        every one is refused, to somebody who may only read
  500 502 503 504            it is made, and that is the answer
  drop                       it is made, and the connection closes without an answer
  hang                       it is made, and no answer comes
  late                       504, and it is made 0.6 seconds later
  lost                       504, and it is never made
  page                       502 with the page of a proxy, and it is never made
  silent                     no answer comes, and it is never made

GET /busy/STATUS/TIMES/WAIT makes it answer the next TIMES requests with STATUS, whatever they
are, and ask for WAIT with a Retry-After header, unless WAIT is "no". It does nothing else.

GET /life/SECONDS makes it want a token with every request, and lets the tokens that it
issues live that long. GET /tokens says how many it has issued.

GET /vend/SECONDS/HOW makes it hand out a key to S3 with each table, to a client that asks
for one. It lasts that long, and is among the table's properties if HOW is "config", and in
a list of credentials if HOW is "list". s3_proxy.py knows these keys. With 0 seconds it
hands out no more. GET /address/URL makes it say that S3 is there, and GET /restrict/JSON
sends that text along as the table's read restrictions.

GET /sign/NAME/REGION makes it want a signature with every request, for that service and
region of AWS, by one of the keys in KEYS, and has AWS's own library for Python say whether
it is right. GET /key gives the second one away, as AWS does to the containers that it runs.
GET /seen says which token the last request had besides. GET /move/URL makes it send
everybody there.

It also takes the requests that a client sends to a proxy, for a catalog at any address.
"""

import copy
import hashlib
import http.server
import json
import os
import re
import socketserver
import sys
import threading
import time
import urllib.parse
import uuid

warehouse = sys.argv[2]
if "://" not in warehouse:
    warehouse = "file://" + os.path.abspath(warehouse)
lock = threading.RLock()
tables = {}
state = {
    "mode": "ok", "busy": None, "life": None, "vend": None, "address": None, "restrict": None,
    "sign": None, "seen": "none", "move": None,
}
issued = {}

# Each key's secret, and the token without which it is of no use.
KEYS = {"AKIDUSER": ("se/cret+1", None), "ASIDGUEST": ("se/cret+2", "a+token/=")}
SIGNATURE = re.compile(
    "AWS4-HMAC-SHA256 Credential=([^/]+)/[0-9]{8}/([^/]+)/([^/]+)/aws4_request, *"
    "SignedHeaders=([^,]+), *Signature=([0-9a-f]{64})"
)


def now():
    return int(time.time() * 1000)


def write(table):
    """Give a table's metadata a new file and return its location."""
    folder = table["metadata"]["location"] + "/metadata"
    path = "%s/%05d-%s.metadata.json" % (folder, table["version"], uuid.uuid4())
    if path.startswith("file://"):
        os.makedirs(folder[len("file://") :], exist_ok=True)
        with open(path[len("file://") :], "w") as f:
            json.dump(table["metadata"], f)
    return path


def field_ids(type_):
    if isinstance(type_, str):
        return []
    if type_["type"] == "struct":
        return [i for f in type_["fields"] for i in [f["id"]] + field_ids(f["type"])]
    if type_["type"] == "list":
        return [type_["element-id"]] + field_ids(type_["element"])
    return [type_["key-id"], type_["value-id"]] + field_ids(type_["key"]) + field_ids(type_["value"])


def numbered(fields):
    return [{"field-id": 1000 + i, **f} for i, f in enumerate(fields)]


def create(namespace, request):
    properties = dict(request.get("properties") or {})
    fields = numbered((request.get("partition-spec") or {}).get("fields", []))
    order = request.get("write-order") or {"order-id": 0, "fields": []}
    location = request.get("location") or "%s/%s/%s" % (warehouse, namespace, request["name"])
    return {
        "version": 0,
        "metadata": {
            "format-version": int(properties.pop("format-version", 2)),
            "table-uuid": str(uuid.uuid4()),
            "location": location,
            "last-sequence-number": 0,
            "last-updated-ms": now(),
            "last-column-id": max(field_ids(request["schema"])),
            "current-schema-id": 0,
            "schemas": [{**request["schema"], "schema-id": 0}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": fields}],
            "last-partition-id": max([f["field-id"] for f in fields] + [999]),
            "default-sort-order-id": order["order-id"],
            "sort-orders": [order],
            "properties": properties,
            "snapshots": [],
            "snapshot-log": [],
            "refs": {},
        },
    }


def refusal(metadata, requirements):
    """The requirement that a table does not meet, or None."""
    for need in requirements:
        kind = need["type"]
        if kind == "assert-table-uuid":
            met = need["uuid"] == metadata["table-uuid"]
        elif kind == "assert-ref-snapshot-id":
            ref = metadata["refs"].get(need["ref"], {})
            met = need.get("snapshot-id") == ref.get("snapshot-id")
        elif kind == "assert-current-schema-id":
            met = need["current-schema-id"] == metadata["current-schema-id"]
        elif kind == "assert-last-assigned-field-id":
            met = need["last-assigned-field-id"] == metadata["last-column-id"]
        else:
            met = True
        if not met:
            return kind
    return None


def change(metadata, updates):
    for u in updates:
        action = u["action"]
        if action == "add-snapshot":
            metadata["snapshots"].append(u["snapshot"])
            metadata["last-sequence-number"] = u["snapshot"].get("sequence-number", 0)
        elif action == "set-snapshot-ref":
            ref = {k: v for k, v in u.items() if k not in ("action", "ref-name")}
            metadata["refs"][u["ref-name"]] = ref
            if u["ref-name"] == "main":
                metadata["current-snapshot-id"] = u["snapshot-id"]
                entry = {"snapshot-id": u["snapshot-id"], "timestamp-ms": now()}
                metadata["snapshot-log"].append(entry)
        elif action == "remove-snapshot-ref":
            metadata["refs"].pop(u["ref-name"], None)
        elif action == "remove-snapshots":
            for part in ("snapshots", "snapshot-log"):
                metadata[part] = [
                    s for s in metadata[part] if s["snapshot-id"] not in u["snapshot-ids"]
                ]
        elif action == "set-properties":
            metadata["properties"].update(u["updates"])
        elif action == "remove-properties":
            for key in u["removals"]:
                metadata["properties"].pop(key, None)
        elif action == "add-schema":
            new = max(s["schema-id"] for s in metadata["schemas"]) + 1
            metadata["schemas"].append({**u["schema"], "schema-id": new})
            metadata["last-column-id"] = max([metadata["last-column-id"]] + field_ids(u["schema"]))
        elif action == "set-current-schema":
            last = metadata["schemas"][-1]["schema-id"]
            metadata["current-schema-id"] = last if u["schema-id"] == -1 else u["schema-id"]
        elif action == "add-spec":
            new = max(s["spec-id"] for s in metadata["partition-specs"]) + 1
            fields = numbered(u["spec"]["fields"])
            metadata["partition-specs"].append({"spec-id": new, "fields": fields})
        elif action == "set-default-spec":
            last = metadata["partition-specs"][-1]["spec-id"]
            metadata["default-spec-id"] = last if u["spec-id"] == -1 else u["spec-id"]
        elif action == "add-sort-order":
            new = max(o["order-id"] for o in metadata["sort-orders"]) + 1
            metadata["sort-orders"].append({**u["sort-order"], "order-id": new})
        elif action == "set-default-sort-order":
            last = metadata["sort-orders"][-1]["order-id"]
            chosen = last if u["sort-order-id"] == -1 else u["sort-order-id"]
            metadata["default-sort-order-id"] = chosen
        elif action == "upgrade-format-version":
            metadata["format-version"] = u["format-version"]
        elif action == "set-location":
            metadata["location"] = u["location"]
        else:
            raise ValueError("this catalog does not know the update " + action)
    metadata["last-updated-ms"] = max(now(), metadata["last-updated-ms"])


PAGE = "<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>"


class Catalog(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self, status, body=None, kind="application/json", headers=()):
        data = b"" if body is None else (body if isinstance(body, str) else json.dumps(body)).encode()
        self.send_response(status)
        self.send_header("Content-Type", kind)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def problem(self, status, kind, message="mock"):
        self.answer(status, {"error": {"message": message, "type": kind, "code": status}})

    def loaded(self, name):
        table = tables[name]
        answer = {"metadata-location": table["location"], "metadata": table["metadata"]}
        if state["vend"] and self.headers["X-Iceberg-Access-Delegation"] == "vended-credentials":
            until = now() + int(1000 * float(state["vend"][0]))
            key = {
                "s3.access-key-id": "until-%d" % until,
                "s3.secret-access-key": "secret",
                "s3.session-token": "token-%d" % until,
                "s3.session-token-expires-at-ms": str(until),
            }
            if state["vend"][1] == "config":
                answer["config"] = key
            else:
                answer["storage-credentials"] = [
                    {"prefix": "s3", "config": {**key, "s3.access-key-id": "wrong"}},
                    {"prefix": table["metadata"]["location"], "config": key},
                ]
        if state["address"]:
            answer.setdefault("config", {})["s3.endpoint"] = state["address"]
        if state["restrict"]:
            answer["read-restrictions"] = json.loads(state["restrict"])
        self.answer(200, answer)

    def parts(self):
        # A client gives a proxy the whole address. That of an AWS catalog ends in "iceberg".
        parts = [p for p in urllib.parse.urlsplit(self.path).path.split("/") if p]
        return parts[1:] if parts[0] == "iceberg" else parts

    def misfit(self, body):
        """What is wrong with the signature of a request, or None."""
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials

        given = SIGNATURE.fullmatch(self.headers["Authorization"] or "")
        if not given:
            return "Missing Authentication Token"
        key, region, name, signed, signature = given.groups()
        if [name, region] != state["sign"]:
            return "Credential should be scoped to a valid region."
        if key not in KEYS or KEYS[key][1] != self.headers["X-Amz-Security-Token"]:
            return "The security token included in the request is invalid."
        signed = signed.split(";")
        # Whatever can change what is asked for has to be signed.
        must = ["host", "x-amz-date", "x-amz-content-sha256", "x-amz-security-token"]
        must += ["content-type", "original-authorization", "x-iceberg-access-delegation"]
        if [name for name in must if name in self.headers and name not in signed]:
            return "'Host' or 'X-Amz-Date' must be a 'SignedHeader' in the AWS 'Authorization'"
        if hashlib.sha256(body).hexdigest() != self.headers["X-Amz-Content-SHA256"]:
            return "The body is not what was signed"
        path = urllib.parse.urlsplit(self.path)._replace(scheme="", netloc="").geturl()
        request = AWSRequest(
            method=self.command,
            url="http://" + self.headers["Host"] + path,
            headers={name: self.headers[name] for name in signed},
            data=body,
        )
        request.context["timestamp"] = self.headers["X-Amz-Date"]
        signer = SigV4Auth(Credentials(key, *KEYS[key]), name, region)
        text = signer.string_to_sign(request, signer.canonical_request(request))
        if signer.signature(text, request) == signature:
            return None
        return "The request signature we calculated does not match the signature you provided."

    def is_signed(self, body=b""):
        """Whether the request is signed as it should be, or need not be."""
        state["seen"] = self.headers["Original-Authorization"] or "none"
        if state["move"]:
            self.answer(307, headers=[("Location", state["move"])])
            return False
        misfit = self.misfit(body) if state["sign"] else None
        if misfit:
            self.problem(403, "ForbiddenException", misfit)
        return not misfit

    def is_busy(self):
        """Whether the request was turned away."""
        with lock:
            if not state["busy"] or int(state["busy"][1]) < 1:
                return False
            status, times, wait = state["busy"]
            state["busy"] = [status, int(times) - 1, wait]
        headers = [] if wait == "no" else [("Retry-After", urllib.parse.unquote(wait))]
        body = {"error": {"message": "busy", "type": "SlowDownException", "code": int(status)}}
        self.answer(int(status), body, headers=headers)
        return True

    def signed_in(self):
        """Whether the request has a token that is still good, or needs none."""
        if state["life"] is None:
            return True
        if time.time() - issued.get(self.headers["Authorization"], 0) < state["life"]:
            return True
        self.problem(401, "NotAuthorizedException", "the token has expired")
        return False

    def do_GET(self):
        parts = self.parts()
        if parts[0] == "fault":
            state["mode"] = parts[1]
            return self.answer(200, {"mode": parts[1]})
        if parts[0] == "busy":
            state["busy"] = parts[1:]
            return self.answer(200, {"busy": parts[1:]})
        if parts[0] == "life":
            state["life"] = float(parts[1])
            return self.answer(200, {"life": state["life"]})
        if parts[0] == "tokens":
            return self.answer(200, str(len(issued)), "text/plain")
        if parts[0] == "vend":
            state["vend"] = parts[1:] if float(parts[1]) else None
            return self.answer(200, {"vend": parts[1:]})
        if parts[0] in ("address", "restrict"):
            state[parts[0]] = urllib.parse.unquote(parts[1])
            return self.answer(200, {parts[0]: state[parts[0]]})
        if parts[0] == "sign":
            state["sign"] = parts[1:]
            return self.answer(200, {"sign": parts[1:]})
        if parts[0] == "seen":
            return self.answer(200, state["seen"], "text/plain")
        if parts[0] == "key":
            secret, token = KEYS["ASIDGUEST"]
            key = {"AccessKeyId": "ASIDGUEST", "SecretAccessKey": secret, "Token": token}
            return self.answer(200, {**key, "Expiration": "2100-01-01T00:00:00Z"})
        if parts[0] == "move":
            state["move"] = urllib.parse.unquote(parts[1])
            return self.answer(200, {"move": state["move"]})
        if self.is_busy() or not self.signed_in() or not self.is_signed():
            return
        with lock:
            if parts[1:] == ["config"]:
                return self.answer(200, {"defaults": {}, "overrides": {}})
            if parts[1:] == ["namespaces"]:
                return self.answer(200, {"namespaces": [["db"]]})
            if parts[1:] == ["namespaces", "db"]:
                return self.answer(200, {"namespace": ["db"], "properties": {}})
            if parts[1:] == ["namespaces", "db", "tables"]:
                names = [{"namespace": ["db"], "name": name} for name in tables]
                return self.answer(200, {"identifiers": names})
            if parts[1:4] == ["namespaces", "db", "tables"] and parts[4] in tables:
                return self.loaded(parts[4])
        self.problem(404, "NoSuchTableException", "there is no such table")

    def do_HEAD(self):
        if self.is_signed():
            self.answer(204 if self.parts()[-1] in tables else 404)

    def do_DELETE(self):
        if not self.is_signed():
            return
        with lock:
            tables.pop(self.parts()[-1], None)
        self.answer(204)

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        parts, mode = self.parts(), state["mode"]
        if self.is_busy():
            return
        if parts[-1] == "tokens":
            token = "T%d" % (len(issued) + 1)
            issued["Bearer " + token] = time.time()
            answer = {"access_token": token, "token_type": "bearer", "expires_in": state["life"]}
            return self.answer(200, answer)
        if not self.signed_in() or not self.is_signed(body):
            return
        request = json.loads(body)
        if mode.startswith("409"):
            if mode == "409once":
                state["mode"] = "ok"
            return self.problem(409, "CommitFailedException")
        if mode == "403":
            return self.problem(403, "ForbiddenException")

        if len(parts) == 4:
            name = request["name"]
            if name in tables:
                return self.problem(409, "AlreadyExistsException", "db.%s is there" % name)
            changed = create("db", request)
        else:
            name = parts[4]
            if name not in tables:
                return self.problem(404, "NoSuchTableException", "there is no such table")
            with lock:
                changed = copy.deepcopy(tables[name])
            unmet = refusal(changed["metadata"], request["requirements"])
            if unmet:
                return self.problem(409, "CommitFailedException", "not met: " + unmet)
            change(changed["metadata"], request["updates"])
            changed["version"] += 1

        def make():
            with lock:
                changed["location"] = write(changed)
                tables[name] = changed

        if mode == "late":
            threading.Timer(0.6, make).start()
        elif mode not in ("lost", "page", "silent"):
            make()

        if mode == "ok":
            self.loaded(name)
        elif mode == "drop":
            self.close_connection = True
            self.connection.close()
        elif mode in ("hang", "silent"):
            time.sleep(3600)
        elif mode == "page":
            self.answer(502, PAGE, "text/html")
        else:
            self.problem(504 if mode in ("late", "lost") else int(mode), "InternalServerError")


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


server = Server(("127.0.0.1", int(sys.argv[1])), Catalog)
print(server.server_port, flush=True)
server.serve_forever()
