import concurrent.futures
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
import tempfile
import unittest

from relaybench import Delivery, DemoReceiver, Queue, send, signature, verify


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.path = str(Path(self.scratch.name) / "queue.sqlite")
        self.queue = Queue(self.path)

    def test_canonical_duplicate_and_reopen(self):
        self.assertTrue(self.queue.enqueue("evt-1", {"x": 1, "y": 2}, 10))
        reopened = Queue(self.path)
        self.assertFalse(reopened.enqueue("evt-1", {"y": 2, "x": 1}, 11))
        with self.assertRaisesRegex(ValueError, "different"):
            reopened.enqueue("evt-1", {"x": 2, "y": 2}, 11)
        self.assertEqual(reopened.inspect()["deliveries"][0]["state"], "queued")

    def test_invalid_data(self):
        for event_id, payload in (("invalid header\n", {}), ("v", []),
                                  ("v", {"too_long": "x" * 65536}), ("v", {"x": float("nan")})):
            with self.subTest(event_id=event_id):
                with self.assertRaises(ValueError):
                    self.queue.enqueue(event_id, payload, 0)
        self.assertEqual(self.queue.inspect()["deliveries"], [])

    def test_backoff_exhaustion_and_attempt_log(self):
        self.queue.enqueue("evt", {"x": 1}, 0)
        first = self.queue.claim(0, 3, 10)
        self.queue.complete(first, 1, 429, 3, 2)
        self.assertIsNone(self.queue.claim(2.99, 3, 10))
        second = self.queue.claim(3, 3, 10)
        self.queue.complete(second, 4, None, 3, 2)
        self.assertIsNone(self.queue.claim(7.99, 3, 10))
        third = self.queue.claim(8, 3, 10)
        self.queue.complete(third, 9, 503, 3, 2)
        record = self.queue.inspect()
        self.assertEqual(record["deliveries"][0]["state"], "dead")
        self.assertEqual([n["outcome"] for n in record["attempt_log"]],
                         ["transient_failure", "transient_failure", "retry_exhausted"])

    def test_permanent_error_not_retried(self):
        self.queue.enqueue("evt", {}, 0)
        claim = self.queue.claim(0, 3, 10)
        self.queue.complete(claim, 1, 401, 3, 2)
        self.assertIsNone(self.queue.claim(100, 3, 10))
        self.assertEqual(self.queue.inspect()["attempt_log"][0]["outcome"], "permanent_failure")

    def test_worker_crash_and_fencing(self):
        self.queue.enqueue("evt", {}, 0)
        stale = self.queue.claim(0, 2, 5)
        self.assertFalse(self.queue.complete(stale, 5, 204, 2, 1))
        replacement = self.queue.claim(5, 2, 5)
        self.assertEqual(replacement.attempt, 2)
        self.assertFalse(self.queue.complete(stale, 6, 204, 2, 1))
        self.assertTrue(self.queue.complete(replacement, 6, 204, 2, 1))
        self.assertEqual([x["outcome"] for x in self.queue.inspect()["attempt_log"]],
                         ["lease_expired", "accepted"])

    def test_last_expired_lease_becomes_dead(self):
        self.queue.enqueue("evt", {}, 0)
        self.queue.claim(0, 1, 2)
        self.assertIsNone(self.queue.claim(3, 1, 2))
        self.assertEqual(self.queue.inspect()["deliveries"][0]["state"], "dead")

    def test_concurrent_claim_only_one_worker_wins(self):
        self.queue.enqueue("evt", {}, 0)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(lambda _: self.queue.claim(0, 3, 10), range(8)))
        self.assertEqual(sum(item is not None for item in results), 1)
        self.assertEqual(len(self.queue.inspect()["attempt_log"]), 1)

    def test_concurrent_enqueue_only_one_wins(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            results = list(executor.map(lambda _: self.queue.enqueue("evt", {}, 0), range(8)))
        self.assertEqual(sum(results), 1)

    def test_cli_retries_real_request(self):
        path = str(Path(self.scratch.name) / "demo.sqlite")
        run = subprocess.run([sys.executable, "relaybench.py", "--db", path, "demo"],
                             check=True, capture_output=True, text=True, timeout=10)
        output = json.loads(run.stdout)
        self.assertEqual(output["receiver_side_effects"], 1)
        self.assertEqual(output["deliveries"][0]["state"], "delivered")
        self.assertEqual([row["status"] for row in output["attempt_log"]], [503, 204])

    def test_demo_rejects_nonempty_database_without_consuming_jobs(self):
        self.queue.enqueue("existing-job", {}, 0)
        run = subprocess.run([sys.executable, "relaybench.py", "--db", self.path, "demo"],
                             capture_output=True, text=True, timeout=10)
        self.assertEqual(run.returncode, 2)
        self.assertEqual(self.queue.inspect()["deliveries"][0]["state"], "queued")


class ReceiverTests(unittest.TestCase):
    def test_duplicate_delivery_has_one_side_effect(self):
        key = b"local-demo-fixture"
        with DemoReceiver(key, 0) as receiver:
            worker = threading.Thread(target=receiver.serve_forever, daemon=True)
            worker.start()
            try:
                event = Delivery("event-1", b'{"total":42}', 1, "test")
                duplicate = Delivery(event.event_id, event.body, 2, "test2")
                self.assertEqual(send(event, key, receiver.server_port, int(time.time())), 204)
                self.assertEqual(send(duplicate, key, receiver.server_port, int(time.time())), 204)
                self.assertEqual(receiver.calls, 2)
                self.assertEqual(len(receiver.accepted), 1)
            finally:
                receiver.shutdown()
                worker.join()


class SignatureTests(unittest.TestCase):
    def test_body_id_freshness_and_key_are_authenticated(self):
        secret, stamp, event_id, body = b"demo-fixture", "1000", "event-1", b'{"sum":42}'
        tag = signature(secret, stamp, event_id, body)
        self.assertTrue(verify(secret, stamp, event_id, body, tag, 1000))
        self.assertFalse(verify(secret, stamp, event_id, b'{"sum":43}', tag, 1000))
        self.assertFalse(verify(secret, stamp, "event-2", body, tag, 1000))
        self.assertFalse(verify(secret, stamp, event_id, body, tag, 1301))
        self.assertFalse(verify(secret, stamp, event_id, body, tag, 699))
        self.assertFalse(verify(b"wrong", stamp, event_id, body, tag, 1000))
        self.assertFalse(verify(secret, "x", event_id, body, tag, 1000))


if __name__ == "__main__":
    unittest.main()
