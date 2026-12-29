"""Distributed chat node: Part 1, Lamport clocks."""
import json
import os
import queue
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [
    peer.strip()
    for peer in os.environ.get("PEERS", "").split(",")
    if peer.strip()
]

lock = threading.Lock()
lamport = 0
chat_vc = {NODE_ID: 0}
local_sequence = 0
messages = []
received_ids = set()
delivered_counts = {}
pending_messages = {}

outgoing = {peer: queue.Queue() for peer in PEERS}


def delivery_worker(peer, pending):
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({})
    )

    while True:
        message = pending.get()
        payload = json.dumps(message).encode("utf-8")

        while True:
            request = urllib.request.Request(
                "http://" + peer + message.get(
                    "_endpoint", "/internal/chat"
                ),
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )

            try:
                with opener.open(request, timeout=1.0) as response:
                    response.read()
                    if response.status != 200:
                        raise RuntimeError("Delivery was not acknowledged")
            except Exception:
                time.sleep(0.2)
            else:
                break

        pending.task_done()


def show_received_message(message):
    global lamport

    lamport = max(lamport, message["lamport"]) + 1

    for node, counter in message["vc"].items():
        chat_vc[node] = max(chat_vc.get(node, 0), counter)

    chat_vc[NODE_ID] = chat_vc.get(NODE_ID, 0) + 1

    messages.append({
        "id": message["id"],
        "text": message["text"],
        "from": message["from"],
        "lamport": message["lamport"],
        "vc": message["vc"].copy(),
        "seen": message["seen"].copy(),
    })

    sender = message["from"]
    delivered_counts[sender] = delivered_counts.get(sender, 0) + 1


def drain_pending():
    while True:
        ready_id = None

        for message_id, message in pending_messages.items():
            ready = all(
                delivered_counts.get(node, 0) >= count
                for node, count in message["seen"].items()
            )

            if ready:
                ready_id = message_id
                break

        if ready_id is None:
            return

        message = pending_messages.pop(ready_id)
        show_received_message(message)




store = {}
store_counters = {}


def valid_store_clock(clock):
    return isinstance(clock, dict) and all(
        isinstance(node, str)
        and type(counter) is int
        and counter >= 0
        for node, counter in clock.items()
    )


def clock_leq(left, right):
    return all(
        left.get(node, 0) <= right.get(node, 0)
        for node in set(left) | set(right)
    )


def merge_store_version(key, version):
    incoming_clock = version["vc"]
    current = store.get(key, [])

    store_counters[key] = max(
        store_counters.get(key, 0),
        incoming_clock.get(NODE_ID, 0),
    )

    if any(
        clock_leq(incoming_clock, existing["vc"])
        for existing in current
    ):
        return

    survivors = [
        existing
        for existing in current
        if not clock_leq(existing["vc"], incoming_clock)
    ]

    survivors.append({
        "value": version["value"],
        "vc": incoming_clock.copy(),
    })

    store[key] = survivors


def read_store(handler):
    key = handler.path[len("/kv/"):]

    with lock:
        result = [
            {
                "value": version["value"],
                "vc": version["vc"].copy(),
            }
            for version in store.get(key, [])
        ]

    return handler.reply(200, {"versions": result})


def write_store(handler):
    key = handler.path[len("/kv/"):]

    try:
        data = handler.body()
    except (ValueError, UnicodeDecodeError):
        return handler.reply(400, {"error": "invalid JSON"})

    if not isinstance(data, dict) or "value" not in data:
        return handler.reply(400, {"error": "value is required"})

    context = data.get("context", {})

    if not valid_store_clock(context):
        return handler.reply(400, {"error": "invalid context"})

    with lock:
        new_clock = context.copy()
        next_counter = max(
            store_counters.get(key, 0),
            context.get(NODE_ID, 0),
        ) + 1

        store_counters[key] = next_counter
        new_clock[NODE_ID] = next_counter

        version = {
            "value": data["value"],
            "vc": new_clock,
        }

        merge_store_version(key, version)

        for pending in outgoing.values():
            pending.put({
                "_endpoint": "/internal/kv",
                "key": key,
                "version": version,
            })

    return handler.reply(200, {"ok": True})


def receive_store(handler):
    try:
        data = handler.body()
    except (ValueError, UnicodeDecodeError):
        return handler.reply(400, {"error": "invalid JSON"})

    if (
        not isinstance(data, dict)
        or not isinstance(data.get("key"), str)
        or not isinstance(data.get("version"), dict)
    ):
        return handler.reply(400, {"error": "invalid replication packet"})

    version = data["version"]

    if (
        "value" not in version
        or not valid_store_clock(version.get("vc"))
    ):
        return handler.reply(400, {"error": "invalid version"})

    with lock:
        merge_store_version(data["key"], version)

    return handler.reply(200, {"ok": True})


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()

        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length)
        return json.loads(raw or b"{}")

    def do_GET(self):
        if self.path.startswith("/kv/"):
            return read_store(self)

        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = [message.copy() for message in messages]
            return self.reply(200, {"messages": result})

        return self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport, local_sequence

        if self.path == "/internal/kv":
            return receive_store(self)

        if self.path not in ("/say", "/internal/chat"):
            return self.reply(404, {"error": "not implemented"})

        try:
            data = self.body()
        except (ValueError, UnicodeDecodeError):
            return self.reply(400, {"error": "invalid JSON"})

        if not isinstance(data, dict):
            return self.reply(400, {"error": "expected a JSON object"})

        if self.path == "/say":
            if not isinstance(data.get("text"), str):
                return self.reply(400, {"error": "text must be a string"})

            with lock:
                lamport += 1
                chat_vc[NODE_ID] = chat_vc.get(NODE_ID, 0) + 1
                local_sequence += 1

                message = {
                    "id": f"{NODE_ID}:{local_sequence}",
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": chat_vc.copy(),
                    "seen": delivered_counts.copy(),
                }

                received_ids.add(message["id"])
                messages.append(message)
                delivered_counts[NODE_ID] = (
                    delivered_counts.get(NODE_ID, 0) + 1
                )

                for pending in outgoing.values():
                    pending.put(message.copy())

                drain_pending()

            return self.reply(200, {"ok": True})

        required = ("id", "text", "from", "lamport", "vc", "seen")
        if not all(field in data for field in required):
            return self.reply(400, {"error": "missing message fields"})

        if (
            not isinstance(data["id"], str)
            or not isinstance(data["text"], str)
            or not isinstance(data["from"], str)
            or type(data["lamport"]) is not int
            or data["lamport"] < 0
        ):
            return self.reply(400, {"error": "invalid message fields"})

        if not isinstance(data["vc"], dict) or any(
            not isinstance(node, str)
            or type(counter) is not int
            or counter < 0
            for node, counter in data["vc"].items()
        ):
            return self.reply(400, {"error": "invalid vector clock"})

        if not isinstance(data["seen"], dict) or any(
            not isinstance(node, str)
            or type(counter) is not int
            or counter < 0
            for node, counter in data["seen"].items()
        ):
            return self.reply(400, {"error": "invalid seen counters"})

        with lock:
            if data["id"] not in received_ids:
                received_ids.add(data["id"])
                pending_messages[data["id"]] = {
                    "id": data["id"],
                    "text": data["text"],
                    "from": data["from"],
                    "lamport": data["lamport"],
                    "vc": data["vc"].copy(),
                    "seen": data["seen"].copy(),
                }
                drain_pending()

        return self.reply(200, {"ok": True})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            return write_store(self)

        return self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer, pending in outgoing.items():
    threading.Thread(
        target=delivery_worker,
        args=(peer, pending),
        daemon=True,
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
