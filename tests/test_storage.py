import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from storage import Storage, initial_state, state_hash


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "inventory.db"
        self.db = Storage(self.path)

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def test_four_node_files_start_equal_and_keep_changes_local(self):
        expected = {
            device_id: {"status": "AVAILABLE", "borrowed_by": None, "loan_id": None}
            for device_id in ("DEV-01", "DEV-02", "DEV-03")
        }
        paths = [Path(self.temp.name) / f"M{number}.db" for number in range(1, 5)]
        for path in paths:
            with Storage(path) as db:
                snapshot = db.load()
                self.assertEqual(snapshot["state"], expected)
                self.assertEqual(snapshot["state_version"], 0)
                db.save_state(snapshot["state"], 0, 0, None, -1)

        borrowed = dict(expected)
        borrowed["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M1", "loan_id": "req-001"}
        with Storage(paths[0]) as db:
            db.save_state(borrowed, 1, 1, "M4", 1)

        for index, path in enumerate(paths):
            with Storage(path) as db:
                snapshot = db.load()
                self.assertEqual(snapshot["state"], borrowed if index == 0 else expected)
                self.assertEqual(snapshot["state_version"], 1 if index == 0 else 0)

    def test_devices_sqlite_constraints_reject_invalid_rows(self):
        self.db.save_state(initial_state(), 0, 0, None, -1)
        invalid = (
            ("DEV-01", "Máy chiếu", "AVAILABLE", None, None),  # duplicate ID
            (None, "Máy chiếu", "AVAILABLE", None, None),
            ("", "Máy chiếu", "AVAILABLE", None, None),
            ("DEV-99", "", "AVAILABLE", None, None),
            ("DEV-99", "Máy chiếu", "LOST", None, None),
            ("DEV-99", "Máy chiếu", "available", None, None),
            ("DEV-99", "Máy chiếu", "", None, None),
            ("DEV-99", "Máy chiếu", "AVAILABLE", "M1", None),
            ("DEV-99", "Máy chiếu", "AVAILABLE", None, "req-001"),
            ("DEV-99", "Máy chiếu", "BORROWED", None, "req-001"),
            ("DEV-99", "Máy chiếu", "BORROWED", "M1", None),
        )
        for row in invalid:
            with self.subTest(row=row), self.assertRaises(sqlite3.IntegrityError), self.db.connection:
                self.db.connection.execute(
                    """INSERT INTO devices (device_id, name, status, borrowed_by, active_loan_id)
                       VALUES (?, ?, ?, ?, ?)""",
                    row,
                )
        self.assertEqual(self.db.load()["state"], initial_state())

    def test_state_hash_is_order_independent_and_changes_with_state(self):
        state = initial_state()
        reordered = {
            device_id: dict(reversed(tuple(fields.items())))
            for device_id, fields in reversed(tuple(state.items()))
        }
        self.assertEqual(state_hash(state), state_hash(reordered))

        reordered["DEV-02"] = {"status": "BORROWED", "borrowed_by": "M2", "loan_id": "req-001"}
        self.assertNotEqual(state_hash(state), state_hash(reordered))

    def test_initial_and_round_trip_exact_protocol_hash(self):
        self.assertEqual(self.db.load()["state"], initial_state())
        state = initial_state()
        state["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M2", "loan_id": "req-001"}
        self.db.save_state(state, 1, 3, "M4", 7)
        expected = "sha256:" + hashlib.sha256(json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        self.assertEqual(self.db.connection.execute("SELECT state_hash FROM state_metadata").fetchone()[0], expected)
        self.db.close()
        self.db = Storage(self.path)
        saved = self.db.load()
        self.assertEqual((saved["state"], saved["state_version"], saved["promised_epoch"], saved["monitor"], saved["last_seq"]), (state, 1, 3, "M4", 7))
        self.assertEqual(self.db.connection.execute("SELECT active_loan_id,last_change_version FROM devices WHERE device_id='DEV-01'").fetchone(), ("req-001", 1))

    def test_atomic_rollback_and_epoch_monotonicity(self):
        self.db.save_state(initial_state(), 0, 2, None, -1)
        state = initial_state()
        state["DEV-01"] = {"status":"BORROWED", "borrowed_by":"M1", "loan_id":"r1"}
        # INSERT OR REPLACE fires INSERT triggers rather than UPDATE triggers.
        self.db.connection.execute("CREATE TRIGGER fail_insert BEFORE INSERT ON state_metadata BEGIN SELECT RAISE(ABORT, 'test'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.save_state(state, 1, 2, None, 0)
        self.assertEqual(self.db.load()["state"], initial_state())
        with self.assertRaises(ValueError):
            self.db.save_state(initial_state(), 0, 1, None, -1)
        self.assertEqual(self.db.load()["promised_epoch"], 2)

    def test_stale_token_cannot_replace_state_but_recovery_sync_can(self):
        state = initial_state()
        state["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M1", "loan_id": "req-001"}
        self.db.save_state(state, 5, 1, "M4", 8)
        with self.assertRaisesRegex(ValueError, "state_version cannot decrease"):
            self.db.save_state(initial_state(), 2, 1, "M4", 9)
        saved = self.db.load()
        self.assertEqual((saved["state"], saved["state_version"], saved["last_seq"]), (state, 5, 8))

        # Persist a new epoch promise, then apply the monitor's accepted STATE_SYNC.
        self.db.save_state(state, 5, 2, "M3", -1)
        self.db.save_state(initial_state(), 2, 2, "M3", -1)
        saved = self.db.load()
        self.assertEqual((saved["state"], saved["state_version"], saved["promised_epoch"]),
                         (initial_state(), 2, 2))

    def test_invalid_action_or_result_does_not_create_request(self):
        with self.assertRaisesRegex(ValueError, "invalid action"):
            self.db.save_request("req-bad", "M2", "DEV-01", "STEAL", "SUCCESS", 1)
        with self.assertRaisesRegex(ValueError, "invalid result"):
            self.db.save_request("req-bad", "M2", "DEV-01", "BORROW", "MAYBE", 1)
        self.assertEqual(self.db.load()["request_results"], [])

    def test_save_request_rejects_empty_or_blank_identifiers(self):
        identifiers = {"request_id": "req-001", "node_id": "M2", "device_id": "DEV-99"}
        for field in identifiers:
            for value in ("", " \t", 1):
                with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, field):
                    self.db.save_request(
                        **{**identifiers, field: value}, action="RETURN", result="NOT_FOUND",
                        state_version=None,
                    )
        self.assertEqual(self.db.load()["request_results"], [])

    def test_request_version_must_be_non_negative_integer_if_known(self):
        for version in (-1, "1", 1.5, True):
            with self.subTest(version=version), self.assertRaisesRegex(ValueError, "state_version"):
                self.db.save_request("req-invalid", "M2", "DEV-99", "BORROW", "NOT_FOUND", version)
        self.assertEqual(self.db.load()["request_results"], [])

        self.db.save_request("req-known", "M2", "DEV-01", "BORROW", "SUCCESS", 1)
        self.db.save_request("req-unknown", "M2", "DEV-99", "BORROW", "NOT_FOUND", None)
        rows = self.db.load()["request_results"]
        self.assertEqual([row["state_version"] for row in rows], [1, None])

    def test_request_results_sqlite_rejects_empty_ids_and_invalid_versions(self):
        invalid = (
            ("", "M2", "DEV-99", None),
            ("req-001", " ", "DEV-99", None),
            ("req-001", "M2", "", None),
            ("req-001", "M2", "DEV-99", -1),
            ("req-001", "M2", "DEV-99", 1.5),
        )
        for row in invalid:
            with self.subTest(row=row), self.assertRaises(sqlite3.IntegrityError), self.db.connection:
                self.db.connection.execute(
                    """INSERT INTO request_results
                       (request_id, node_id, requested_device_id, state_version, action, result)
                       VALUES (?, ?, ?, ?, 'BORROW', 'NOT_FOUND')""",
                    row,
                )
        self.assertEqual(self.db.load()["request_results"], [])

    def test_requests_recent_limit_and_payload(self):
        for i in range(52):
            self.db.save_request(f"r{i}", "M2", "missing", "RETURN", "NOT_FOUND", None)
        self.db.save_request("r51", "M2", "missing", "RETURN", "NOT_FOUND", None,
                             {"device_id": "missing"})
        recent = self.db.load()["request_results"]
        self.assertEqual(len(recent), 50)
        self.assertEqual(recent[0]["request_id"], "r2")
        self.assertIsNotNone(recent[-1]["request_payload"])
        with self.assertRaises(ValueError):
            self.db.save_request("r51", "M3", "missing", "RETURN", "NOT_FOUND", None)

    def test_loan_ids_survive_reopen_after_return_clears_active_loan(self):
        state = initial_state()
        state["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M2", "loan_id": "req-borrow"}
        self.db.save_state(state, 1, 1, "M4", 3)
        self.db.save_request("req-borrow", "M2", "DEV-01", "BORROW", "SUCCESS", 1)

        loan_id = state["DEV-01"]["loan_id"]
        self.db.save_state(initial_state(), 2, 1, "M4", 7)
        for _ in range(2):
            self.db.save_request("req-return", "M2", "DEV-01", "RETURN", "SUCCESS", 2,
                                 loan_id=loan_id)
        self.db.save_request("req-failed", "M2", "DEV-99", "RETURN", "NOT_FOUND", None,
                             loan_id=loan_id)

        self.db.close()
        self.db = Storage(self.path)
        saved = self.db.load()
        self.assertIsNone(saved["state"]["DEV-01"]["loan_id"])
        self.assertEqual(
            [(row["request_id"], row["loan_id"]) for row in saved["request_results"]],
            [("req-borrow", "req-borrow"), ("req-return", "req-borrow"), ("req-failed", None)],
        )

    def test_successful_return_requires_loan_id(self):
        for loan_id in (None, "", " "):
            with self.subTest(loan_id=loan_id), self.assertRaisesRegex(ValueError, "loan_id"):
                self.db.save_request("req-return", "M2", "DEV-01", "RETURN", "SUCCESS", 2,
                                     loan_id=loan_id)
        self.assertEqual(self.db.load()["request_results"], [])

    def test_replica_write_rolls_back_if_request_window_cannot_be_saved(self):
        self.db.save_state(initial_state(), 0, 1, "M4", 0)
        self.db.connection.execute("""
            CREATE TRIGGER fail_requests BEFORE INSERT ON request_results
            BEGIN SELECT RAISE(ABORT, 'test write failure'); END
        """)
        state = initial_state()
        state["DEV-01"] = {"status": "BORROWED", "borrowed_by": "M2", "loan_id": "req-001"}
        requests = [{"request_id": "req-001", "node_id": "M2", "device_id": "DEV-01",
                     "action": "BORROW", "result": "SUCCESS", "loan_id": "req-001"}]
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.save_state(state, 1, 1, "M4", 4, recent_requests=requests)
        with Storage(self.path) as reopened:
            saved = reopened.load()
        self.assertEqual((saved["state"], saved["state_version"], saved["last_seq"]),
                         (initial_state(), 0, 0))
        self.assertEqual(saved["request_results"], [])

    def test_sync_replaces_recent_window_in_order_without_losing_local_payload(self):
        self.db.save_request("abandoned", "M2", "DEV-01", "BORROW", "SUCCESS", 2)
        self.db.save_request("keep", "M2", "DEV-01", "RETURN", "NOT_BORROWER", 1,
                             {"action": "RETURN", "device_id": "DEV-01"})
        recent = [
            {"request_id": f"remote-{i}", "node_id": "M3", "device_id": "DEV-99",
             "action": "BORROW", "result": "NOT_FOUND", "loan_id": None}
            for i in range(52)
        ]
        recent.append({"request_id": "keep", "node_id": "M2", "device_id": "DEV-01",
                       "action": "RETURN", "result": "NOT_BORROWER", "loan_id": None})
        self.db.save_state(initial_state(), 1, 2, "M4", -1, recent_requests=recent)
        with Storage(self.path) as reopened:
            rows = reopened.load()["request_results"]
        self.assertEqual([r["request_id"] for r in rows], [r["request_id"] for r in recent[-50:]])
        self.assertEqual(rows[-1]["state_version"], 1)
        self.assertEqual(json.loads(rows[-1]["request_payload"]), {"action": "RETURN", "device_id": "DEV-01"})
        self.assertIsNone(rows[0]["request_payload"])

    def test_skip_versions_does_not_invent_device_change_versions(self):
        self.db.save_state(initial_state(), 0, 0, None, -1)
        self.db.save_state(initial_state(), 3, 1, "M4", 0)
        self.assertTrue(all(row[0] is None for row in self.db.connection.execute("SELECT last_change_version FROM devices")))


if __name__ == "__main__":
    unittest.main()
