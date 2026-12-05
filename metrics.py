"""Performance metrics collector for Token Ring Lab (docs/PROTOCOL.md section 13)."""

from collections import Counter
import time


class MetricsCollector:
    """Collects wait hops, wait time, token round-trip time, and messages per CS."""

    def __init__(self, node_id, n_nodes=4, clock=time.monotonic):
        self.node_id = node_id
        self.n_nodes = max(int(n_nodes), 1)
        self.clock = clock

        self._pending = {}
        self._hops_samples = []
        self._wait_samples = []
        self._msg_samples = []

        self._last_monitor_token_at = None
        self._last_monitor_epoch = None
        self._round_trip_samples = []

        self.heartbeat_messages = 0
        self.control_messages = 0

    def on_submit(self, request_id, epoch, max_seq_seen, now=None):
        """Record when a local request is submitted and starts waiting for the token."""
        if not request_id or request_id in self._pending:
            return
        if now is None:
            now = self.clock()
        self._pending[request_id] = {
            "epoch": epoch,
            "start_seq": max_seq_seen,
            "started_at": now,
            "messages": 0,
        }

    def on_cs_enter(self, request_id, epoch, token_seq, now=None):
        """Record when a submitted request enters the critical section with the token."""
        entry = self._pending.pop(request_id, None)
        if entry is None:
            return
        if now is None:
            now = self.clock()
        self._wait_samples.append(max(0.0, now - entry["started_at"]))
        self._msg_samples.append(entry["messages"])

        # PROTOCOL §13: drop hop sample if epoch changed between submit and CS entry.
        if epoch == entry["epoch"] and token_seq >= entry["start_seq"]:
            self._hops_samples.append(token_seq - entry["start_seq"])

    def on_cancel(self, request_id):
        """Drop a pending request if it completed without entering CS (e.g. NO_QUORUM)."""
        self._pending.pop(request_id, None)

    def on_event(self, kind, data, now=None):
        """Observe RingNode events to count TOKEN/TOKEN_ACK messages and round-trips."""
        if now is None:
            now = self.clock()
        if kind == "MESSAGE_SENT" and isinstance(data, dict):
            msg_type = data.get("type")
            if msg_type == "HEARTBEAT":
                self.heartbeat_messages += 1
            elif msg_type in ("TOKEN", "TOKEN_ACK"):
                self.control_messages += 1
                for entry in self._pending.values():
                    entry["messages"] += 1
        elif kind == "TOKEN" and isinstance(data, dict) and data.get("action") == "received":
            if data.get("monitor") == self.node_id:
                epoch = data.get("epoch")
                if (
                    self._last_monitor_token_at is not None
                    and self._last_monitor_epoch == epoch
                ):
                    self._round_trip_samples.append(max(0.0, now - self._last_monitor_token_at))
                self._last_monitor_token_at = now
                self._last_monitor_epoch = epoch

    def summary(self):
        """Return aggregated metrics suitable for snapshot() and Observer view."""
        hops_dist = dict(sorted(Counter(self._hops_samples).items()))
        return {
            "node_id": self.node_id,
            "n_nodes": self.n_nodes,
            "theoretical_avg_hops": self.n_nodes / 2.0,
            "cs_count": len(self._wait_samples),
            "hops_count": len(self._hops_samples),
            "avg_hops": _avg(self._hops_samples),
            "min_hops": min(self._hops_samples) if self._hops_samples else None,
            "max_hops": max(self._hops_samples) if self._hops_samples else None,
            "hops_distribution": hops_dist,
            "avg_wait_s": _avg(self._wait_samples),
            "round_trip_count": len(self._round_trip_samples),
            "avg_round_trip_s": _avg(self._round_trip_samples),
            "min_round_trip_s": min(self._round_trip_samples) if self._round_trip_samples else None,
            "max_round_trip_s": max(self._round_trip_samples) if self._round_trip_samples else None,
            "avg_messages_per_cs": _avg(self._msg_samples),
            "total_token_messages": self.control_messages,
            "heartbeat_messages": self.heartbeat_messages,
        }


def _avg(values):
    return sum(values) / len(values) if values else None

