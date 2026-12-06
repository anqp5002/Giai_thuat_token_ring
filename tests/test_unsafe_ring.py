import threading
import time
import unittest
from unittest.mock import patch

from unsafe_ring import UnsafeRing


class UnsafeRingTests(unittest.TestCase):
    def test_th3_concurrent_borrows_report_multiple_successes(self):
        node_ids = ("M1", "M2", "M3", "M4")
        ring = UnsafeRing(node_ids, ["DEV-01"])
        after_read = threading.Barrier(len(node_ids), timeout=5)

        def wait_after_read(delay):
            after_read.wait()
            time.sleep(delay)

        # Mọi lượt mượn phải đọc xong trước khi lượt đầu tiên ghi.
        with patch("unsafe_ring.sleep", side_effect=wait_after_read):
            futures = [ring.submit(node_id, "DEV-01", "BORROW") for node_id in node_ids]
            results = [future.result(timeout=10) for future in futures]

        successes = [result for result in results if result["result"] == "SUCCESS"]
        print(f"TH3 (Tắt Token Ring): {len(successes)} SUCCESS", flush=True)
        self.assertGreater(len(successes), 1)
        snapshot = ring.snapshot()
        self.assertCountEqual(
            [result["request_id"] for result in successes],
            [write["request_id"] for write in snapshot["writes"]],
        )
        self.assertEqual(snapshot["state"]["DEV-01"]["borrowed_by"], snapshot["writes"][-1]["node_id"])

    def test_sequential_operations_use_token_ring_result_codes(self):
        ring = UnsafeRing(["M1", "M2"], ["DEV-01"], delay=0)

        def submit(node_id, action, device_id="DEV-01"):
            return ring.submit(node_id, device_id, action).result(timeout=5)

        borrow = submit("M1", "BORROW")
        self.assertEqual(borrow["result"], "SUCCESS")
        self.assertEqual(submit("M2", "BORROW")["result"], "ALREADY_BORROWED")
        self.assertEqual(submit("M2", "RETURN")["result"], "NOT_BORROWER")
        self.assertEqual(submit("M1", "BORROW", "DEV-99")["result"], "NOT_FOUND")
        self.assertEqual(submit("M1", "RETURN")["result"], "SUCCESS")

        snapshot = ring.snapshot()
        self.assertEqual(snapshot["state"]["DEV-01"]["status"], "AVAILABLE")
        self.assertEqual([write["loan_id"] for write in snapshot["writes"]], [borrow["request_id"]] * 2)
        snapshot["writes"].clear()
        snapshot["state"]["DEV-01"]["status"] = "BORROWED"
        self.assertEqual(len(ring.snapshot()["writes"]), 2)
        self.assertEqual(ring.snapshot()["state"]["DEV-01"]["status"], "AVAILABLE")
