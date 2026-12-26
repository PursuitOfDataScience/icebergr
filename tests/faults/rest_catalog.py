"""A REST catalog that makes a change and then loses the answer.

usage: python3 -I rest_catalog.py PORT WAREHOUSE

It listens on 127.0.0.1, on a free port if PORT is 0, and prints the port. WAREHOUSE is
a directory, or an address like s3://bucket, where it writes no metadata files: a client
has the metadata from its answers. GET /fault/MODE sets what happens to every change to a
table from then on:

  ok                         it is made, and answered
  409once                    the next one is refused, and the rest are made
  409all                     every one is refused
  500 502 503 504            it is made, and that is the answer
  drop                       it is made, and the connection closes without an answer
  hang                       it is made, and no answer comes
  late                       504, and it is made 0.6 seconds later
  lost                       504, and it is never made
  page                       502 with the page of a proxy, and it is never made
  silent                     no answer comes, and it is never made

GET /life/SECONDS makes it want a token with every request, and lets the tokens that it
issues live that long. GET /tokens says how many it has issued.
"""

import copy
import http.server
import json
import os
import socketserver
import sys
import threading
import time
import uuid

warehouse = sys.argv[2]
if "://" not in warehouse:
    warehouse = "file://" + os.path.abspath(warehouse)
lock = threading.RLock()
tables = {}
state = {"mode": "ok", "life": None}
issued = {}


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

    def answer(self, status, body=None, kind="application/json"):
        data = b"" if body is None else (body if isinstance(body, str) else json.dumps(body)).encode()
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def problem(self, status, kind, message="mock"):
        self.answer(status, {"error": {"message": message, "type": kind, "code": status}})

    def loaded(self, name):
        table = tables[name]
        self.answer(200, {"metadata-location": table["location"], "metadata": table["metadata"]})

    def parts(self):
        return [p for p in self.path.split("?")[0].split("/") if p]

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
        if parts[0] == "life":
            state["life"] = float(parts[1])
            return self.answer(200, {"life": state["life"]})
        if parts[0] == "tokens":
            return self.answer(200, str(len(issued)), "text/plain")
        if not self.signed_in():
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
        self.answer(204 if self.parts()[-1] in tables else 404)

    def do_DELETE(self):
        with lock:
            tables.pop(self.parts()[-1], None)
        self.answer(204)

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        parts, mode = self.parts(), state["mode"]
        if parts[-1] == "tokens":
            token = "T%d" % (len(issued) + 1)
            issued["Bearer " + token] = time.time()
            answer = {"access_token": token, "token_type": "bearer", "expires_in": state["life"]}
            return self.answer(200, answer)
        if not self.signed_in():
            return
        request = json.loads(body)
        if mode.startswith("409"):
            if mode == "409once":
                state["mode"] = "ok"
            return self.problem(409, "CommitFailedException")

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
