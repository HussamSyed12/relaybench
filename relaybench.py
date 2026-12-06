"""Durable, signed webhook delivery to a fixed loopback receiver."""
from __future__ import annotations

import argparse
import hashlib
import hmac
import http.client
import json
import os
import re
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY = 65_536
ID = re.compile(r"[a-zA-Z0-9._:-]{1,100}")
ROUTE = "/webhooks/demo"


@dataclass(frozen=True)
class Delivery:
    event_id: str
    body: bytes
    attempt: int
    lease: str


def signature(secret: bytes, stamp: str, event_id: str, body: bytes) -> str:
    message = f"v1\n{stamp}\n{event_id}\n".encode("ascii") + body
    return "sha256=" + hmac.new(secret, message, hashlib.sha256).hexdigest()


def verify(secret: bytes, stamp: str, event_id: str, body: bytes,
           supplied: str, now: int, window: int = 300) -> bool:
    if not (re.fullmatch(r"[0-9]{1,12}", stamp) and ID.fullmatch(event_id)
            and re.fullmatch(r"sha256=[a-f0-9]{64}", supplied)):
        return False
    return abs(now - int(stamp)) <= window and hmac.compare_digest(
        signature(secret, stamp, event_id, body), supplied
    )


class Queue:
    def __init__(self, path: str):
        self.path = path
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS deliveries(
                    id TEXT PRIMARY KEY, body BLOB NOT NULL,
                    state TEXT NOT NULL CHECK(state IN
                        ('queued','sending','retry','delivered','dead')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    due REAL NOT NULL, lease TEXT, lease_until REAL);
                CREATE INDEX IF NOT EXISTS delivery_due_idx ON deliveries(state, due, id);
                CREATE TABLE IF NOT EXISTS attempts(
                    event_id TEXT REFERENCES deliveries(id), n INTEGER,
                    started REAL NOT NULL, finished REAL, outcome TEXT, status INTEGER,
                    PRIMARY KEY(event_id,n));
            """)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=10)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            yield db
        finally:
            db.close()

    def enqueue(self, event_id: str, payload: object, now: float) -> bool:
        if not ID.fullmatch(event_id):
            raise ValueError("event ID must be 1-100 safe ASCII characters")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                          allow_nan=False).encode("utf-8")
        if len(body) > MAX_BODY:
            raise ValueError("payload exceeds 64 KiB")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT body FROM deliveries WHERE id=?",
                                  (event_id,)).fetchone()
            if existing:
                if existing["body"] != body:
                    raise ValueError("event ID already exists with different data")
                db.commit()
                return False
            db.execute("INSERT INTO deliveries(id,body,state,due) VALUES(?,?,'queued',?)",
                       (event_id, body, now))
            db.commit()
            return True

    def claim(self, now: float, max_attempts: int, lease_seconds: float) -> Delivery | None:
        token = secrets.token_hex(16)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""UPDATE attempts SET finished=?,outcome='lease_expired'
                          WHERE finished IS NULL AND EXISTS (
                            SELECT 1 FROM deliveries AS d WHERE d.id=attempts.event_id
                            AND d.attempts=attempts.n AND d.state='sending' AND d.lease_until<=?)""",
                       (now, now))
            db.execute("""UPDATE deliveries SET state=CASE WHEN attempts>=? THEN 'dead'
                           ELSE 'retry' END, due=?, lease=NULL,lease_until=NULL
                          WHERE state='sending' AND lease_until<=?""",
                       (max_attempts, now, now))
            row = db.execute("""SELECT id, body, attempts FROM deliveries
                                WHERE (state='queued' OR state='retry') AND due<=?
                                ORDER BY due,id LIMIT 1""", (now,)).fetchone()
            if row is None:
                db.commit()
                return None
            attempt = row["attempts"] + 1
            db.execute("""UPDATE deliveries SET state='sending', attempts=?, lease=?, lease_until=?
                          WHERE id=?""", (attempt, token, now + lease_seconds, row["id"]))
            db.execute("INSERT INTO attempts(event_id,n,started) VALUES(?,?,?)",
                       (row["id"], attempt, now))
            db.commit()
            return Delivery(row["id"], row["body"], attempt, token)

    def complete(self, delivery: Delivery, now: float, code: int | None,
                 max_attempts: int, base_delay: float) -> bool:
        transient = code is None or code == 429 or 500 <= code <= 599
        if code is not None and 200 <= code <= 299:
            state, outcome = "delivered", "accepted"
        elif transient and delivery.attempt < max_attempts:
            state, outcome = "retry", "transient_failure"
        else:
            state = "dead"
            outcome = "retry_exhausted" if transient else "permanent_failure"
        delay = min(300, base_delay * 2 ** min(delivery.attempt - 1, 16))
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            updated = db.execute("""UPDATE deliveries SET state=?, due=?, lease=NULL, lease_until=NULL
                                    WHERE id=? AND state='sending' AND lease=? AND lease_until>?""",
                                 (state, now + (delay if state == "retry" else 0),
                                  delivery.event_id, delivery.lease, now)).rowcount
            if updated:
                db.execute("""UPDATE attempts SET finished=?,outcome=?,status=?
                              WHERE event_id=? AND n=?""",
                           (now, outcome, code, delivery.event_id, delivery.attempt))
            db.commit()
            return bool(updated)

    def inspect(self) -> dict:
        with self.connect() as db:
            db.execute("BEGIN")
            result = {
                "deliveries": [dict(row) for row in db.execute(
                    "SELECT id,state,attempts,due FROM deliveries ORDER BY id")],
                "attempt_log": [dict(row) for row in db.execute(
                    "SELECT * FROM attempts ORDER BY event_id,n")],
            }
            db.commit()
            return result


def send(delivery: Delivery, secret: bytes, port: int, now: int) -> int | None:
    # No user-supplied hostname, proxy, redirect following, or DNS resolution.
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    stamp = str(now)
    try:
        client.request("POST", ROUTE, delivery.body, {
            "Content-Type": "application/json",
            "X-Relay-Id": delivery.event_id,
            "X-Relay-Timestamp": stamp,
            "X-Relay-Signature": signature(secret, stamp, delivery.event_id, delivery.body),
        })
        return client.getresponse().status
    except (OSError, http.client.HTTPException):
        return None
    finally:
        client.close()


def tick(queue: Queue, secret: bytes, port: int, max_attempts: int = 4,
         delay: float = 1.0, clock=time.time) -> bool:
    item = queue.claim(clock(), max_attempts, lease_seconds=15)
    if item is None:
        return False
    code = send(item, secret, port, int(clock()))
    return queue.complete(item, clock(), code, max_attempts, delay)


class DemoReceiver(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, secret: bytes, port: int, fail_first: int = 0):
        super().__init__(("127.0.0.1", port), ReceiverHandler)
        self.secret = secret
        self.fail_first = fail_first
        self.accepted = {}
        self.calls = 0
        self.lock = threading.Lock()


class ReceiverHandler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(3)

    def log_message(self, *args):
        pass

    def reply(self, status: int):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        if self.path != ROUTE:
            self.reply(404)
            return
        length = self.headers.get("Content-Length", "")
        if (not re.fullmatch(r"[0-9]{1,6}", length) or int(length) > MAX_BODY
                or self.headers.get("Transfer-Encoding") is not None):
            self.reply(400)
            return
        try:
            body = self.rfile.read(int(length))
        except OSError:
            self.reply(408)
            return
        event_id = self.headers.get("X-Relay-Id", "")
        if len(body) != int(length) or not verify(
            self.server.secret, self.headers.get("X-Relay-Timestamp", ""), event_id,
            body, self.headers.get("X-Relay-Signature", ""), int(time.time())
        ):
            self.reply(401)
            return
        digest = hashlib.sha256(body).digest()
        with self.server.lock:
            self.server.calls += 1
            if event_id in self.server.accepted:
                status = 204 if self.server.accepted[event_id] == digest else 409
            elif self.server.fail_first:
                self.server.fail_first -= 1
                status = 503
            else:
                self.server.accepted[event_id] = digest
                status = 204
        self.reply(status)


def demo(queue: Queue):
    if queue.inspect()["deliveries"]:
        raise ValueError("demo requires a new, empty database; choose a new --db path")
    secret = secrets.token_bytes(32)
    with DemoReceiver(secret, 0, fail_first=1) as receiver:
        thread = threading.Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        try:
            now = time.time()
            event_id = "demo-" + secrets.token_hex(4)
            queue.enqueue(event_id, {"type": "invoice.paid", "amount_cents": 4200}, now)
            # Advance only the scheduler's due clock, not the receiver's clock.
            for offset in (0, 2):
                tick(queue, secret, receiver.server_port, clock=lambda: now + offset)
            result = queue.inspect()
            result["deliveries"] = [x for x in result["deliveries"] if x["id"] == event_id]
            result["attempt_log"] = [x for x in result["attempt_log"] if x["event_id"] == event_id]
            result["receiver_side_effects"] = len(receiver.accepted)
            if [x["status"] for x in result["attempt_log"]] != [503, 204]:
                raise RuntimeError("demo did not observe expected failure and retry; use a fresh queue")
            print(json.dumps(result, indent=2))
        finally:
            receiver.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="relaybench.sqlite")
    sub = parser.add_subparsers(dest="command", required=True)
    add = sub.add_parser("enqueue")
    add.add_argument("event_id")
    add.add_argument("payload", help="JSON object")
    sub.add_parser("status")
    sub.add_parser("demo")
    receiver = sub.add_parser("receiver")
    worker = sub.add_parser("worker")
    for command in (receiver, worker):
        command.add_argument("--port", type=int, default=8087)
    receiver.add_argument("--fail-first", type=int, default=0)
    worker.add_argument("--once", action="store_true")
    args = parser.parse_args()
    try:
        if args.command == "receiver":
            if not 0 < args.port <= 65535 or args.fail_first < 0:
                raise ValueError("invalid port or failure count")
            with DemoReceiver(load_secret(), args.port, args.fail_first) as server:
                print(f"Receiver listening on 127.0.0.1:{server.server_port}", flush=True)
                server.serve_forever()
            return
        queue = Queue(args.db)
        if args.command == "enqueue":
            added = queue.enqueue(args.event_id, json.loads(args.payload), time.time())
            print("queued" if added else "duplicate ignored")
        elif args.command == "status":
            print(json.dumps(queue.inspect(), indent=2))
        elif args.command == "demo":
            demo(queue)
        elif args.command == "worker":
            if not 0 < args.port <= 65535:
                raise ValueError("port must be between 1 and 65535")
            secret = load_secret()
            while True:
                worked = tick(queue, secret, args.port)
                if args.once:
                    return
                if not worked:
                    time.sleep(0.25)
    except KeyboardInterrupt:
        return
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(2, f"relaybench: {exc}\n")


def load_secret() -> bytes:
    secret = os.environ.get("RELAYBENCH_SECRET", "").encode("utf-8")
    if len(secret) < 32:
        raise ValueError("set RELAYBENCH_SECRET to at least 32 bytes")
    return secret


if __name__ == "__main__":
    main()
