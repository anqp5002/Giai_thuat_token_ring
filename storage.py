"""SQLite replica storage for the Token Ring Lab protocol (section 12)."""
import hashlib
import json
import sqlite3

DEVICE_NAMES = {
    "DEV-01": "Máy chiếu Sony #01",
    "DEV-02": "Kit Arduino #02",
    "DEV-03": "Kit Arduino #03",
}
REQUEST_ACTIONS = {"BORROW", "RETURN"}
REQUEST_RESULTS = {"SUCCESS", "ALREADY_BORROWED", "NOT_BORROWER", "NOT_FOUND", "NO_QUORUM"}


def initial_state():
    return {key: {"status": "AVAILABLE", "borrowed_by": None, "loan_id": None}
            for key in DEVICE_NAMES}


def state_hash(state):
    """Use the exact Python json.dumps defaults required by PROTOCOL.md."""
    encoded = json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


class Storage:
    """One instance per node database. Calls are synchronous; do not share across threads."""

    def __init__(self, db_path="inventory.db", cluster_id="lab-demo-01"):
        self.path = str(db_path)
        self.cluster_id = cluster_id
        self.connection = sqlite3.connect(self.path)
        with self.connection:
            self.connection.executescript("""
                CREATE TABLE IF NOT EXISTS devices (
                    device_id TEXT NOT NULL PRIMARY KEY CHECK(length(device_id) > 0),
                    name TEXT NOT NULL CHECK(length(name) > 0),
                    status TEXT NOT NULL CHECK(status IN ('AVAILABLE', 'BORROWED')),
                    borrowed_by TEXT, active_loan_id TEXT, last_change_version INTEGER,
                    CHECK ((status='AVAILABLE' AND borrowed_by IS NULL AND active_loan_id IS NULL)
                        OR (status='BORROWED' AND borrowed_by IS NOT NULL AND active_loan_id IS NOT NULL))
                );
                CREATE TABLE IF NOT EXISTS state_metadata (
                    id INTEGER PRIMARY KEY CHECK(id=1), cluster_id TEXT NOT NULL,
                    state_version INTEGER NOT NULL CHECK(state_version>=0), state_hash TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS protocol_state (
                    id INTEGER PRIMARY KEY CHECK(id=1), current_epoch INTEGER NOT NULL,
                    monitor_id TEXT, last_seq INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS request_results (
                    ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL UNIQUE CHECK(length(trim(request_id)) > 0),
                    node_id TEXT NOT NULL CHECK(length(trim(node_id)) > 0),
                    requested_device_id TEXT NOT NULL CHECK(length(trim(requested_device_id)) > 0),
                    action TEXT NOT NULL, result TEXT NOT NULL,
                    state_version INTEGER CHECK(
                        state_version IS NULL OR (typeof(state_version) = 'integer' AND state_version >= 0)
                    ),
                    request_payload TEXT,
                    loan_id TEXT
                );
            """)
        row = self.connection.execute("SELECT cluster_id FROM state_metadata WHERE id=1").fetchone()
        if row and row[0] != cluster_id:
            self.connection.close()
            raise ValueError("database belongs to a different cluster")

    def load(self):
        """Return protocol-shaped state and the most recent 50 stored request results."""
        meta = self.connection.execute("SELECT state_version FROM state_metadata WHERE id=1").fetchone()
        if meta is None:
            state, version = initial_state(), 0
        else:
            rows = self.connection.execute("SELECT device_id,status,borrowed_by,active_loan_id FROM devices ORDER BY device_id")
            state = {key: {"status": status, "borrowed_by": borrower, "loan_id": loan}
                     for key, status, borrower, loan in rows}
            version = meta[0]
        protocol = self.connection.execute("SELECT current_epoch,monitor_id,last_seq FROM protocol_state WHERE id=1").fetchone()
        rows = self.connection.execute("""SELECT request_id,node_id,requested_device_id,action,result,
                  state_version,request_payload,loan_id FROM request_results ORDER BY ordinal DESC LIMIT 50""").fetchall()
        requests = [dict(zip(("request_id", "node_id", "device_id", "action", "result", "state_version", "request_payload", "loan_id"), row)) for row in reversed(rows)]
        return {"state": state, "state_version": version,
                "promised_epoch": protocol[0] if protocol else 0,
                "monitor": protocol[1] if protocol else None,
                "last_seq": protocol[2] if protocol else -1,
                "request_results": requests}

    def save_state(self, state, version, epoch, monitor, seq):
        """Persist an accepted snapshot. Use seq=-1 when applying STATE_SYNC."""
        if not isinstance(version, int) or isinstance(version, bool) or version < 0:
            raise ValueError("version must be a non-negative integer")
        if not isinstance(epoch, int) or isinstance(epoch, bool) or epoch < 0:
            raise ValueError("epoch must be a non-negative integer")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < -1:
            raise ValueError("seq must be an integer >= -1")
        if not isinstance(state, dict):
            raise ValueError("state must be a dictionary")
        for key, value in state.items():
            if not isinstance(key, str) or not key or not isinstance(value, dict) or set(value) != {"status", "borrowed_by", "loan_id"}:
                raise ValueError("invalid device state")
            status, borrower, loan = value["status"], value["borrowed_by"], value["loan_id"]
            if not ((status == "AVAILABLE" and borrower is None and loan is None) or
                    (status == "BORROWED" and isinstance(borrower, str) and borrower and isinstance(loan, str) and loan)):
                raise ValueError("invalid device status or loan")
        digest = state_hash(state)
        with self.connection:
            old_protocol = self.connection.execute("SELECT current_epoch FROM protocol_state WHERE id=1").fetchone()
            if old_protocol and epoch < old_protocol[0]:
                raise ValueError("promised epoch cannot decrease")
            previous = self.load()
            old_version, old_state = previous["state_version"], previous["state"]
            if seq >= 0 and epoch == previous["promised_epoch"] and version < old_version:
                raise ValueError("state_version cannot decrease for a token in the same epoch")
            old_rows = {row[0]: (row[1], row[2]) for row in self.connection.execute("SELECT device_id,name,last_change_version FROM devices")}
            self.connection.execute("DELETE FROM devices")
            seed_state = initial_state() if version == 0 else {}
            for key, value in state.items():
                name, last = old_rows.get(key, (DEVICE_NAMES.get(key, key),
                                               0 if old_version == 0 and key in old_state else None))
                if version == 0 and value == seed_state.get(key):
                    last = 0
                elif version in (old_version, old_version + 1) and key in old_state and old_state[key] == value:
                    pass
                elif key in old_state and version == old_version + 1:
                    last = version
                else:
                    last = None  # intermediate changes cannot be inferred from a snapshot
                self.connection.execute("INSERT INTO devices VALUES (?,?,?,?,?,?)", (key, name, value["status"], value["borrowed_by"], value["loan_id"], last))
            self.connection.execute("INSERT OR REPLACE INTO state_metadata VALUES (1,?,?,?)", (self.cluster_id, version, digest))
            self.connection.execute("INSERT OR REPLACE INTO protocol_state VALUES (1,?,?,?)", (epoch, monitor, seq))

    def save_request(
        self, request_id, node_id, device_id, action, result, state_version,
        request_payload=None, *, loan_id=None,
    ):
        """Store a result. Successful returns require the previous active loan ID."""
        for field, value in (("request_id", request_id), ("node_id", node_id), ("device_id", device_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field} must be a non-empty string")
        if state_version is not None and (type(state_version) is not int or state_version < 0):
            raise ValueError("state_version must be a non-negative integer or None")
        if not isinstance(action, str) or action not in REQUEST_ACTIONS:
            raise ValueError(f"invalid action: {action!r}")
        if not isinstance(result, str) or result not in REQUEST_RESULTS:
            raise ValueError(f"invalid result: {result!r}")

        if result != "SUCCESS":
            loan_id = None
        elif action == "BORROW":
            loan_id = request_id
        elif action == "RETURN" and (not isinstance(loan_id, str) or not loan_id.strip()):
            raise ValueError("loan_id is required for a successful RETURN")

        if request_payload is not None and not isinstance(request_payload, str):
            request_payload = json.dumps(request_payload, sort_keys=True, separators=(",", ":"))
        with self.connection:
            old = self.connection.execute(
                """SELECT node_id, requested_device_id, action, result, request_payload, loan_id
                   FROM request_results WHERE request_id = ?""",
                (request_id,),
            ).fetchone()
            if old:
                old_payload, old_loan_id = old[4:]
                if (
                    old[:4] != (node_id, device_id, action, result)
                    or (old_payload is not None and request_payload is not None and old_payload != request_payload)
                    or (result == "SUCCESS" and action == "RETURN" and old_loan_id is not None
                        and old_loan_id != loan_id)
                ):
                    raise ValueError("conflicting request_id")
                self.connection.execute(
                    """UPDATE request_results SET request_payload = COALESCE(request_payload, ?),
                       loan_id = ? WHERE request_id = ?""",
                    (request_payload, loan_id, request_id),
                )
            else:
                self.connection.execute("INSERT INTO request_results(request_id,node_id,requested_device_id,action,result,state_version,request_payload,loan_id) VALUES (?,?,?,?,?,?,?,?)", (request_id,node_id,device_id,action,result,state_version,request_payload,loan_id))

    def close(self):
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
