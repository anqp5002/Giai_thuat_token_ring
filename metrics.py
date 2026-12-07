"""Observer-side metrics defined in PROTOCOL.md section 13.

Pass the same Metrics.on_event callback to every RingNode in the local
simulation. The observer callback order defines each message-count interval.
Durations are differences between readings from the same node's clock.
"""

from collections import Counter
from dataclasses import dataclass
from threading import RLock


@dataclass(frozen=True)
class _Pending:
    epoch: int
    max_seq_seen: int
    token_messages: int
    heartbeat_messages: int
    monotonic_time: float | None


class Metrics:
    """Aggregate ordered observer events with synchronized access to samples."""

    def __init__(self, member_count=4):
        if isinstance(member_count, bool) or not isinstance(member_count, int) or member_count < 1:
            raise ValueError("member_count must be a positive integer")
        self.member_count = member_count
        self._lock = RLock()
        self._pending = {}
        self._token_messages = 0
        self._heartbeat_messages = 0
        self._hops = []
        self._wait_seconds = []
        self._message_counts = []
        self._heartbeat_counts = []
        self._rounds = []
        self._last_monitor_receipt = None

    def message_sent(self, message):
        """Record one MESSAGE_SENT payload, including every retransmission."""
        kind = message.get("type")
        with self._lock:
            if kind in ("TOKEN", "TOKEN_ACK"):
                self._token_messages += 1
            elif kind == "HEARTBEAT":
                self._heartbeat_messages += 1

    def submit(self, request_id, epoch, max_seq_seen, *, monotonic_time=None):
        """Mark a request's submit boundary; max_seq_seen may initially be -1."""
        with self._lock:
            if request_id in self._pending:
                raise ValueError("request_id is already pending")
            self._pending[request_id] = _Pending(
                epoch, max_seq_seen, self._token_messages, self._heartbeat_messages, monotonic_time
            )

    def enter_cs(self, request_id, epoch, seq, *, monotonic_time=None):
        """Close the measurement at CS entry, including rejected operations."""
        with self._lock:
            pending = self._pending.get(request_id)
            if pending is None:
                raise ValueError(f"CS entry without a pending submit: {request_id!r}")
            hops = seq - pending.max_seq_seen if epoch == pending.epoch else None
            if hops is not None and hops < 0:
                raise ValueError("sequence decreased within the same epoch")
            elapsed = None
            if pending.monotonic_time is not None and monotonic_time is not None:
                elapsed = monotonic_time - pending.monotonic_time
                if elapsed < 0:
                    raise ValueError("request monotonic clock moved backwards")
            del self._pending[request_id]
            if hops is not None:
                self._hops.append(hops)
            if elapsed is not None:
                self._wait_seconds.append(elapsed)
            self._message_counts.append(self._token_messages - pending.token_messages)
            self._heartbeat_counts.append(self._heartbeat_messages - pending.heartbeat_messages)

    def cancel(self, request_id):
        """Discard a pending sample, if one exists."""
        with self._lock:
            self._pending.pop(request_id, None)

    def monitor_token_received(self, monitor_id, epoch, monotonic_time):
        """Record a local monotonic timestamp from the node acting as monitor.

        Never calculate an interval across monitor identities or epochs.
        """
        with self._lock:
            previous = self._last_monitor_receipt
            if previous is not None and previous[:2] == (monitor_id, epoch):
                elapsed = monotonic_time - previous[2]
                if elapsed < 0:
                    raise ValueError("monitor monotonic clock moved backwards")
                self._rounds.append(elapsed)
            self._last_monitor_receipt = (monitor_id, epoch, monotonic_time)

    def on_event(self, kind, data):
        """Consume RingNode observer events without adding fields to network messages."""
        if kind == "MESSAGE_SENT":
            self.message_sent(data)
        elif kind == "REQUEST_QUEUED":
            key = (data["node_id"], data["request_id"])
            self.submit(key, data["epoch"], data["max_seq_seen"], monotonic_time=data["monotonic_time"])
        elif kind == "REQUEST_ENTER_CS":
            key = (data["node_id"], data["request_id"])
            with self._lock:
                # One sample per submission, even if recovery requeues it.
                if key in self._pending:
                    self.enter_cs(key, data["epoch"], data["seq"], monotonic_time=data["monotonic_time"])
        elif kind in ("REQUEST_DONE", "REQUEST_CANCELLED"):
            self.cancel((data["node_id"], data["request_id"]))
        elif (kind == "TOKEN" and data["action"] == "received"
              and data["node_id"] == data["monitor"]):
            self.monitor_token_received(data["node_id"], data["epoch"], data["monotonic_time"])
        elif kind == "ROLE_CHANGED":
            with self._lock:
                last = self._last_monitor_receipt
                if last and data["node_id"] == last[0] and (
                    data["monitor"] != last[0] or data["status"] != "ACTIVE"
                ):
                    self._last_monitor_receipt = None

    def report(self):
        """Return independent copies of all samples and hop distribution."""
        with self._lock:
            hops = list(self._hops)
            return {
                "hops": {
                    "samples": hops,
                    "mean": sum(hops) / len(hops) if hops else None,
                    "distribution": dict(sorted(Counter(hops).items())),
                    "theoretical_n_over_2": self.member_count / 2,
                },
                "wait_seconds": list(self._wait_seconds),
                "token_round_seconds": list(self._rounds),
                "messages_per_cs": list(self._message_counts),
                "heartbeats_per_cs": list(self._heartbeat_counts),
            }
