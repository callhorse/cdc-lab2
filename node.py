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




bank_balance = 1000
bank_snapshot_sequence = 0

bank_peers = {
    peer.rsplit(":", 1)[0]: peer
    for peer in PEERS
}

bank_send_sequence = {
    node: 0
    for node in bank_peers
}

bank_receive_sequence = {
    node: 1
    for node in bank_peers
}

bank_receive_buffer = {
    node: {}
    for node in bank_peers
}

bank_snapshots = {}


def enqueue_bank(target, event):
    bank_send_sequence[target] += 1

    packet = {
        "_endpoint": "/internal/bank",
        "from": NODE_ID,
        "seq": bank_send_sequence[target],
        "event": event.copy(),
    }

    outgoing[bank_peers[target]].put(packet)


def start_bank_snapshot(snapshot_id, first_sender=None):
    if snapshot_id in bank_snapshots:
        return

    open_channels = set(bank_peers)

    if first_sender is not None:
        open_channels.discard(first_sender)

    bank_snapshots[snapshot_id] = {
        "balance": bank_balance,
        "in_flight": {
            node: []
            for node in bank_peers
        },
        "open_channels": open_channels,
    }

    for target in bank_peers:
        enqueue_bank(target, {
            "type": "marker",
            "snapshot_id": snapshot_id,
        })


def apply_bank_event(sender, event):
    global bank_balance

    if event["type"] == "transfer":
        amount = event["amount"]

        for snapshot in bank_snapshots.values():
            if sender in snapshot["open_channels"]:
                snapshot["in_flight"][sender].append(amount)

        bank_balance += amount
        return

    snapshot_id = event["snapshot_id"]

    if snapshot_id not in bank_snapshots:
        start_bank_snapshot(snapshot_id, first_sender=sender)
    else:
        bank_snapshots[snapshot_id]["open_channels"].discard(sender)


def receive_bank(handler):
    try:
        data = handler.body()
    except (ValueError, UnicodeDecodeError):
        return handler.reply(400, {"error": "invalid JSON"})

    if not isinstance(data, dict):
        return handler.reply(400, {"error": "invalid bank packet"})

    sender = data.get("from")
    sequence = data.get("seq")
    event = data.get("event")

    if (
        not isinstance(sender, str)
        or sender not in bank_peers
        or type(sequence) is not int
        or sequence < 1
        or not isinstance(event, dict)
    ):
        return handler.reply(400, {"error": "invalid bank packet"})

    kind = event.get("type")

    if kind == "transfer":
        if type(event.get("amount")) is not int or event["amount"] <= 0:
            return handler.reply(400, {"error": "invalid amount"})
    elif kind == "marker":
        if (
            not isinstance(event.get("snapshot_id"), str)
            or not event["snapshot_id"]
        ):
            return handler.reply(400, {"error": "invalid snapshot id"})
    else:
        return handler.reply(400, {"error": "unknown bank event"})

    with lock:
        expected = bank_receive_sequence[sender]

        if sequence >= expected:
            bank_receive_buffer[sender].setdefault(
                sequence, event.copy()
            )

            while (
                bank_receive_sequence[sender]
                in bank_receive_buffer[sender]
            ):
                current = bank_receive_sequence[sender]
                next_event = bank_receive_buffer[sender].pop(current)

                apply_bank_event(sender, next_event)
                bank_receive_sequence[sender] += 1

    return handler.reply(200, {"ok": True})


def transfer_money(handler):
    global bank_balance

    try:
        data = handler.body()
    except (ValueError, UnicodeDecodeError):
        return handler.reply(400, {"error": "invalid JSON"})

    if not isinstance(data, dict):
        return handler.reply(400, {"error": "expected a JSON object"})

    target = data.get("to")
    amount = data.get("amount")

    if not isinstance(target, str) or target not in bank_peers:
        return handler.reply(400, {"error": "unknown target"})

    if type(amount) is not int or amount <= 0:
        return handler.reply(400, {"error": "amount must be positive"})

    with lock:
        if amount > bank_balance:
            insufficient = True
        else:
            insufficient = False
            bank_balance -= amount

            enqueue_bank(target, {
                "type": "transfer",
                "amount": amount,
            })

    if insufficient:
        return handler.reply(400, {"error": "insufficient funds"})

    return handler.reply(200, {"ok": True})


def create_bank_snapshot(handler):
    global bank_snapshot_sequence

    with lock:
        bank_snapshot_sequence += 1
        snapshot_id = (
            f"{NODE_ID}:snapshot:{bank_snapshot_sequence}"
        )

        start_bank_snapshot(snapshot_id)

    return handler.reply(200, {"id": snapshot_id})


def read_bank_snapshot(handler):
    snapshot_id = handler.path[len("/snapshot/"):]

    with lock:
        snapshot = bank_snapshots.get(snapshot_id)

        if snapshot is None:
            result = None
        else:
            result = {
                "done": not snapshot["open_channels"],
                "balance": snapshot["balance"],
                "in_flight": {
                    node: amounts.copy()
                    for node, amounts
                    in snapshot["in_flight"].items()
                },
            }

    if result is None:
        return handler.reply(404, {"error": "unknown snapshot"})

    return handler.reply(200, result)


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
        if self.path == "/balance":
            with lock:
                current_balance = bank_balance
            return self.reply(200, {"balance": current_balance})

        if self.path.startswith("/snapshot/"):
            return read_bank_snapshot(self)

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

        if self.path == "/transfer":
            return transfer_money(self)

        if self.path == "/snapshot":
            return create_bank_snapshot(self)

        if self.path == "/internal/bank":
            return receive_bank(self)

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
