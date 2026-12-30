"""One node of the cluster: chat, replicated store and bank account, ordered by logical clocks.

All state is in memory and protected by one lock. Nodes talk to each other through one reliable
FIFO channel per peer: an outbox, a thread that sends it with retries, and sequence numbers so that
the receiver can ignore duplicates.
"""
import http.client
import json
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}        # {"node-b": "node-b:8000", ...}

lock = threading.Condition()        # protects everything below; notified when an outbox gets a message


# --- Channels between nodes: every message arrives exactly once and in the order it was sent ---

outbox = {p: deque() for p in PEERS}        # peer -> (seq, message) not yet acknowledged
last_sent = dict.fromkeys(PEERS, 0)         # peer -> seq of the newest message put in its outbox
last_received = dict.fromkeys(PEERS, 0)     # peer -> seq of the newest message handled from it


def send(peer, message):
    """Queue a message for one peer. Never blocks. Call with the lock held."""
    last_sent[peer] += 1
    outbox[peer].append((last_sent[peer], message))
    lock.notify_all()


def broadcast(message):
    for peer in PEERS:
        send(peer, message)


def sender(peer):
    """Background thread, one per peer: send the oldest messages again and again until acknowledged."""
    while True:
        with lock:
            while not outbox[peer]:
                lock.wait()
            batch = list(islice(outbox[peer], 100))
        try:
            post(PEERS[peer], "/internal", {"from": NODE_ID, "batch": batch})
        except (OSError, http.client.HTTPException):
            time.sleep(0.2)
            continue
        with lock:
            for _ in batch:
                outbox[peer].popleft()


def post(address, path, body):
    connection = http.client.HTTPConnection(address, timeout=1)     # a cut network hangs, it does not fail
    try:
        connection.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        response = connection.getresponse()
        response.read()
        if response.status != 200:
            raise http.client.HTTPException(f"HTTP {response.status}")
    finally:
        connection.close()


def receive(peer, batch):
    """Handle a batch from a peer. After a lost acknowledgement it comes again: skip what we know."""
    with lock:
        for seq, message in batch:
            if seq > last_received[peer]:
                last_received[peer] = seq
                HANDLERS[message["type"]](peer, message)


# --- Vector clocks: {"node-a": 2, "node-b": 1}, a missing node counts as 0 ---

def merge(x, y):
    """The maximum of every counter."""
    return {n: max(x.get(n, 0), y.get(n, 0)) for n in x.keys() | y.keys()}


def covers(x, y):
    """True if every counter in x is at least the one in y: x is equal to y or after it."""
    return all(x.get(n, 0) >= count for n, count in y.items())


# --- Chat ---

log = []            # messages in the order this node showed them
shown = {}          # node -> how many messages from it are in the log
waiting = []        # (seen, message) that arrived before a message they depend on
lamport = 0
vc = {}             # vector clock of the chat: node -> number of events (sent or received messages)


def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
        broadcast({"type": "chat", "message": message, "seen": dict(shown)})
        show(message)


def on_chat(peer, message):
    """Show the message if we have everything its sender had, else keep it until we do."""
    waiting.append((message["seen"], message["message"]))
    while ready := next((w for w in waiting if covers(shown, w[0])), None):
        waiting.remove(ready)
        deliver(ready[1])


def deliver(message):
    """The receive event: only now, not on arrival, the clocks move."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    vc.update(merge(vc, message["vc"]))
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
    show(message)


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


HANDLERS = {"chat": on_chat}


# --- HTTP ---

class Handler(BaseHTTPRequestHandler):
    timeout = 5         # do not keep a thread forever when the other side disappears

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def handle_request_with(self, route):
        try:
            status, answer = route()
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            status, answer = 400, {"error": f"bad request: {e!r}"}
        self.reply(status, answer)

    def do_GET(self):
        self.handle_request_with(self.get)

    def do_POST(self):
        self.handle_request_with(self.post)

    def get(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            with lock:
                return 200, {"messages": list(log)}
        return 404, {"error": "not found"}

    def post(self):
        body = self.body()
        if self.path == "/internal":
            receive(body["from"], body["batch"])
            return 200, {}
        if self.path == "/say":
            say(body["text"])
            return 200, {"ok": True}
        return 404, {"error": "not found"}

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    for p in PEERS:
        threading.Thread(target=sender, args=(p,), daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
