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

        # PROTOCOL §13: drop hop sample if epoch changed or start_seq is unknown (< 0).
        if (
            epoch == entry["epoch"]
            and entry["start_seq"] >= 0
            and token_seq >= entry["start_seq"]
        ):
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


def _weighted_avg(summaries, value_key, weight_key):
    total_weight = 0
    weighted_sum = 0.0
    for s in summaries:
        val = s.get(value_key)
        weight = s.get(weight_key, 0) or 0
        if val is not None and weight > 0:
            weighted_sum += val * weight
            total_weight += weight
    return weighted_sum / total_weight if total_weight > 0 else None


def merge_cluster_metrics(summaries):
    """Aggregate per-node MetricsCollector.summary() dicts for Observer cluster view."""
    valid = [s for s in summaries if isinstance(s, dict) and s]
    if not valid:
        return {
            "node_id": "CLUSTER",
            "n_nodes": 0,
            "theoretical_avg_hops": 0.0,
            "cs_count": 0,
            "hops_count": 0,
            "avg_hops": None,
            "min_hops": None,
            "max_hops": None,
            "hops_distribution": {},
            "avg_wait_s": None,
            "round_trip_count": 0,
            "avg_round_trip_s": None,
            "min_round_trip_s": None,
            "max_round_trip_s": None,
            "avg_messages_per_cs": None,
            "total_token_messages": 0,
            "heartbeat_messages": 0,
        }

    n_nodes = max((s.get("n_nodes", 0) or 0) for s in valid) or len(valid)
    hops_dist = Counter()
    for s in valid:
        for hops, count in (s.get("hops_distribution") or {}).items():
            hops_dist[hops] += count

    min_hops_vals = [s["min_hops"] for s in valid if s.get("min_hops") is not None]
    max_hops_vals = [s["max_hops"] for s in valid if s.get("max_hops") is not None]
    min_rt_vals = [s["min_round_trip_s"] for s in valid if s.get("min_round_trip_s") is not None]
    max_rt_vals = [s["max_round_trip_s"] for s in valid if s.get("max_round_trip_s") is not None]

    return {
        "node_id": "CLUSTER",
        "n_nodes": n_nodes,
        "theoretical_avg_hops": n_nodes / 2.0,
        "cs_count": sum(s.get("cs_count", 0) or 0 for s in valid),
        "hops_count": sum(s.get("hops_count", 0) or 0 for s in valid),
        "avg_hops": _weighted_avg(valid, "avg_hops", "hops_count"),
        "min_hops": min(min_hops_vals) if min_hops_vals else None,
        "max_hops": max(max_hops_vals) if max_hops_vals else None,
        "hops_distribution": dict(sorted(hops_dist.items())),
        "avg_wait_s": _weighted_avg(valid, "avg_wait_s", "cs_count"),
        "round_trip_count": sum(s.get("round_trip_count", 0) or 0 for s in valid),
        "avg_round_trip_s": _weighted_avg(valid, "avg_round_trip_s", "round_trip_count"),
        "min_round_trip_s": min(min_rt_vals) if min_rt_vals else None,
        "max_round_trip_s": max(max_rt_vals) if max_rt_vals else None,
        "avg_messages_per_cs": _weighted_avg(valid, "avg_messages_per_cs", "cs_count"),
        "total_token_messages": sum(s.get("total_token_messages", 0) or 0 for s in valid),
        "heartbeat_messages": sum(s.get("heartbeat_messages", 0) or 0 for s in valid),
    }

