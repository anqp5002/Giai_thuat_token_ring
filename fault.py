"""Fault tolerance layer (heartbeat, quorum, epoch recovery, ring election, rejoin)
for the Token Ring Lab protocol (docs/PROTOCOL.md sections 2-12).
"""
import copy
import time
import uuid

STATUS_SYNCING = "SYNCING"
STATUS_ACTIVE = "ACTIVE"
STATUS_REJOINING = "REJOINING"

MESSAGE_TYPES = frozenset({
    "TOKEN",
    "TOKEN_ACK",
    "TOKEN_LOST",
    "HEARTBEAT",
    "EPOCH_PROPOSE",
    "EPOCH_VOTE",
    "ELECTION",
    "COORDINATOR",
    "JOIN_REQUEST",
    "STATE_SYNC",
})

EPOCH_EXEMPT = frozenset({
    "EPOCH_PROPOSE",
    "EPOCH_VOTE",
    "JOIN_REQUEST",
    "STATE_SYNC",
})

DEFAULT_TIMEOUTS = {
    "HEARTBEAT_INTERVAL": 1.0,
    "NODE_DEAD": 3.0,
    "TOKEN_PASS_DELAY": 0.5,
    "ACK_TIMEOUT": 1.0,
    "ACK_RETRIES": 2,
    "TOKEN_TIMEOUT": 6.0,
    "VOTE_TIMEOUT": 2.0,
    "ELECTION_TIMEOUT": 3.0,
}

RECENT_REQUESTS_LIMIT = 50


def make_message(msg_type, sender, to, epoch, lamport, **fields):
    """Build a protocol message with the exact 6-field header plus payload fields."""
    if msg_type not in MESSAGE_TYPES:
        raise ValueError(f"unknown message type: {msg_type!r}")
    msg = {
        "type": msg_type,
        "from": sender,
        "to": to,
        "epoch": epoch,
        "lamport": lamport,
        "msg_id": str(uuid.uuid4()),
    }
    msg.update(fields)
    return msg


def quorum_size(n):
    """Return majority quorum floor(N/2) + 1."""
    return n // 2 + 1


def ring_order(config):
    """Return node IDs sorted in fixed ring order by `num`."""
    nodes = sorted(config["nodes"], key=lambda node: node["num"])
    return [node["id"] for node in nodes]


def pick_latest_state(votes):
    """Select (state_version, state) from the vote with the highest state_version."""
    accepted = [v for v in votes if v.get("accept", True) and v.get("state") is not None]
    if not accepted:
        return 0, {}
    best = max(accepted, key=lambda v: v.get("state_version", 0))
    return best.get("state_version", 0), copy.deepcopy(best["state"])


def merge_recent_requests(lists, limit=RECENT_REQUESTS_LIMIT):
    """Merge recent_requests lists, deduplicating by request_id and keeping at most `limit` newest."""
    ordered = {}
    for req_list in lists:
        if not req_list:
            continue
        for item in req_list:
            req_id = item.get("request_id")
            if not req_id:
                continue
            if req_id in ordered:
                ordered.pop(req_id)
            ordered[req_id] = copy.deepcopy(item)
    items = list(ordered.values())
    if len(items) > limit:
        return items[-limit:]
    return items


class Membership:
    """Tracks peer heartbeats, liveness, quorum, and ring successor order."""

    def __init__(self, node_id, config):
        self.node_id = node_id
        self.config = config
        self.ring = ring_order(config)
        self.nums = {node["id"]: node["num"] for node in config["nodes"]}
        if node_id not in self.nums:
            raise ValueError(f"unknown node_id: {node_id!r}")
        self.n = len(self.ring)
        self.quorum = quorum_size(self.n)
        timeouts = {**DEFAULT_TIMEOUTS, **config.get("timeouts", {})}
        self.node_dead_timeout = float(timeouts["NODE_DEAD"])
        self._peers = {}
        self._known_live_peers = set()

    def record_heartbeat(self, node_id, status, monitor, epoch, state_version, now):
        """Record a received HEARTBEAT from `node_id` at monotonic time `now`."""
        if node_id == self.node_id or node_id not in self.nums:
            return
        self._peers[node_id] = {
            "last_seen": now,
            "status": status,
            "monitor": monitor,
            "epoch": epoch,
            "state_version": state_version,
        }
        self._known_live_peers.add(node_id)

    def is_alive(self, node_id, now):
        """True if `node_id` is self or an ACTIVE peer with heartbeat within NODE_DEAD."""
        if node_id == self.node_id:
            return True
        info = self._peers.get(node_id)
        if info is None:
            return False
        return info["status"] == STATUS_ACTIVE and (now - info["last_seen"]) <= self.node_dead_timeout

    def is_heard(self, node_id, now):
        """True if `node_id` is self or a peer (any status) with heartbeat within NODE_DEAD."""
        if node_id == self.node_id:
            return True
        info = self._peers.get(node_id)
        if info is None:
            return False
        return (now - info["last_seen"]) <= self.node_dead_timeout

    def members_alive(self, now):
        """Return list of alive node IDs in ring order (always includes self)."""
        return [nid for nid in self.ring if self.is_alive(nid, now)]

    def members_heard(self, now):
        """Return list of heard node IDs in ring order regardless of status (for cold start)."""
        return [nid for nid in self.ring if self.is_heard(nid, now)]

    def heard_peers(self, now):
        """Return peer info dicts for all peers heard within NODE_DEAD."""
        return [
            info for nid, info in self._peers.items()
            if (now - info["last_seen"]) <= self.node_dead_timeout
        ]

    def dead_since_last_check(self, now):
        """Return peer IDs that have exceeded NODE_DEAD since the previous check."""
        newly_dead = []
        for nid in self.ring:
            if nid in self._known_live_peers:
                info = self._peers.get(nid)
                if info is None or (now - info["last_seen"]) > self.node_dead_timeout:
                    self._known_live_peers.remove(nid)
                    newly_dead.append(nid)
        return newly_dead

    def next_alive_successor(self, after, now, any_status=False):
        """Return the next alive node ID after `after` in ring order, or None if none."""
        if after not in self.nums:
            return None
        idx = self.ring.index(after)
        for offset in range(1, self.n):
            candidate = self.ring[(idx + offset) % self.n]
            if any_status:
                if self.is_heard(candidate, now):
                    return candidate
            else:
                if self.is_alive(candidate, now):
                    return candidate
        return None

    def has_quorum(self, now):
        """True when at least `quorum` nodes are alive."""
        return len(self.members_alive(now)) >= self.quorum

    def has_heard_quorum(self, now):
        """True when at least `quorum` nodes have recent heartbeats in any status."""
        return len(self.members_heard(now)) >= self.quorum

    def max_num_id(self, ids):
        """Return the node ID with the largest `num` from `ids`."""
        return max(ids, key=lambda nid: self.nums[nid])


class FaultHost:
    """Host interface that RingNode (or FakeHost in tests) implements for FaultManager."""

    def next_lamport(self):
        raise NotImplementedError

    def send(self, msg):
        raise NotImplementedError

    def emit(self, kind, data):
        raise NotImplementedError

    def persist_protocol(self, promised_epoch, monitor):
        raise NotImplementedError

    def local_replica(self):
        raise NotImplementedError

    def discard_token(self):
        raise NotImplementedError

    def reset_max_seq(self, value):
        raise NotImplementedError

    def install_token(self, epoch, seq, holder, monitor, state_version, state, recent_requests):
        raise NotImplementedError

    def apply_state_sync(self, state_version, state, recent_requests):
        raise NotImplementedError

    def set_token_monitor(self, monitor):
        raise NotImplementedError

    def on_rejoining(self):
        raise NotImplementedError

    def on_rejoined(self, recent_requests):
        raise NotImplementedError


class FaultManager:
    """Implements heartbeat, quorum, epoch recovery (§7), election (§8), and rejoin (§9)."""

    def __init__(self, node_id, config, host, clock=time.monotonic):
        self.node_id = node_id
        self.config = config
        self.host = host
        self.clock = clock
        self.membership = Membership(node_id, config)

        timeouts = {**DEFAULT_TIMEOUTS, **config.get("timeouts", {})}
        self.heartbeat_interval = float(timeouts["HEARTBEAT_INTERVAL"])
        self.node_dead_timeout = float(timeouts["NODE_DEAD"])
        self.token_timeout = float(timeouts["TOKEN_TIMEOUT"])
        self.vote_timeout = float(timeouts["VOTE_TIMEOUT"])
        self.election_timeout = float(timeouts["ELECTION_TIMEOUT"])

        self.promised_epoch = 0
        self.monitor = None
        self.status = STATUS_SYNCING

        self._peers = [nid for nid in self.membership.ring if nid != self.node_id]
        self._last_tick = None
        self._last_heartbeat_sent = None
        self._sync_started_at = None
        self._last_join_sent = None
        self._last_token_seen_at = None
        self._last_can_write = False
        self._saw_heartbeat_monitor = False

        self._epoch_proposal = None
        self._election_in_progress = False
        self._election_started_at = None
        self._election_cold_start = False
        self._election_retry_after = None
        self._last_applied_coordinator = None
        self._pending_token_lost = None
        self._deferred_token_lost = None
        self._cold_start_synced_epoch = None

    def start(self, promised_epoch=0, monitor=None):
        """Initialize node in SYNCING state and broadcast JOIN_REQUEST + initial HEARTBEAT."""
        now = self.clock()
        self.promised_epoch = promised_epoch
        self.monitor = monitor
        self.status = STATUS_SYNCING
        self._last_tick = now
        self._sync_started_at = now
        self._last_can_write = False
        self._saw_heartbeat_monitor = False
        self._epoch_proposal = None
        self._election_in_progress = False
        self._election_retry_after = None
        self._last_applied_coordinator = None
        self._pending_token_lost = None
        self._deferred_token_lost = None
        self._cold_start_synced_epoch = None
        self._send_join_requests(now)
        self._send_heartbeats(now)

    def _send(self, msg_type, to, **fields):
        msg = make_message(
            msg_type,
            self.node_id,
            to,
            self.promised_epoch,
            self.host.next_lamport(),
            **fields,
        )
        self.host.send(msg)
        return msg

    def _send_heartbeats(self, now):
        rep = self.host.local_replica()
        hb_monitor = None if self.status == STATUS_SYNCING else self.monitor
        for peer in self._peers:
            self._send(
                "HEARTBEAT",
                peer,
                monitor=hb_monitor,
                state_version=rep["state_version"],
                status=self.status,
            )
        self._last_heartbeat_sent = now

    def _send_join_requests(self, now):
        for peer in self._peers:
            self._send("JOIN_REQUEST", peer)
        self._last_join_sent = now

    def _set_status(self, new_status):
        if self.status != new_status:
            self.status = new_status
            self.host.emit("ROLE_CHANGED", {"node_id": self.node_id, "status": self.status, "monitor": self.monitor})

    def _set_monitor(self, new_monitor):
        if self.monitor != new_monitor:
            self.monitor = new_monitor
            self.host.emit("ROLE_CHANGED", {"node_id": self.node_id, "status": self.status, "monitor": self.monitor})

    def _update_quorum_status(self, now):
        cw = self.can_write(now)
        if cw != self._last_can_write:
            self._last_can_write = cw
            self.host.emit("QUORUM_CHANGED", {"node_id": self.node_id, "can_write": cw})

    def _enter_rejoining(self, now=None):
        if now is None:
            now = self.clock()
        if self.status == STATUS_REJOINING:
            return
        self._set_status(STATUS_REJOINING)
        self._epoch_proposal = None
        self._election_in_progress = False
        self._election_retry_after = None
        self._last_applied_coordinator = None
        self.host.discard_token()
        self.host.on_rejoining()
        self._update_quorum_status(now)
        self._send_join_requests(now)

    def on_unfreeze(self, now=None):
        """Check whether a freeze gap exceeded NODE_DEAD and transition to REJOINING if so."""
        if now is None:
            now = self.clock()
        if self.status == STATUS_ACTIVE and self._last_tick is not None:
            if (now - self._last_tick) > self.node_dead_timeout:
                self._enter_rejoining(now)
        self._last_tick = now

    def tick(self, now=None):
        """Advance timers: heartbeats, NODE_DEAD, cold start, election, vote, and token timeouts."""
        if now is None:
            now = self.clock()

        if self._last_tick is not None and (now - self._last_tick) > self.node_dead_timeout:
            if self.status == STATUS_ACTIVE:
                self._enter_rejoining(now)
        self._last_tick = now

        if self._last_heartbeat_sent is None or (now - self._last_heartbeat_sent) >= self.heartbeat_interval:
            self._send_heartbeats(now)

        dead_peers = self.membership.dead_since_last_check(now)
        if self.status == STATUS_ACTIVE and (
            self.monitor is None
            or self.monitor in dead_peers
            or (self.monitor != self.node_id and not self.membership.is_alive(self.monitor, now))
        ):
            if not self._election_in_progress and (
                self._election_retry_after is None or now >= self._election_retry_after
            ):
                self._start_election(now, cold_start=False)

        self._update_quorum_status(now)

        if self.status in (STATUS_SYNCING, STATUS_REJOINING):
            if self._last_join_sent is None or (now - self._last_join_sent) >= self.election_timeout:
                self._send_join_requests(now)

            if (
                self.status == STATUS_SYNCING
                and self._sync_started_at is not None
                and (now - self._sync_started_at) >= self.election_timeout
                and not self._saw_heartbeat_monitor
                and self.monitor is None
                and self.membership.has_heard_quorum(now)
                and not self._election_in_progress
                and (self._election_retry_after is None or now >= self._election_retry_after)
            ):
                self._start_election(now, cold_start=True)

        if self._election_in_progress and (now - self._election_started_at) >= self.election_timeout:
            self._election_in_progress = False
            if self.status == STATUS_ACTIVE and (
                self.monitor is None
                or (self.monitor != self.node_id and not self.membership.is_alive(self.monitor, now))
            ):
                self._start_election(now, cold_start=False)
            elif (
                self.status == STATUS_SYNCING
                and not self._saw_heartbeat_monitor
                and self.monitor is None
                and self.membership.has_heard_quorum(now)
            ):
                self._start_election(now, cold_start=True)

        if self._epoch_proposal is not None and (now - self._epoch_proposal["started_at"]) >= self.vote_timeout:
            rejected_max = self._epoch_proposal["rejected_max"]
            reason = self._epoch_proposal["reason"]
            cold_start = self._epoch_proposal["cold_start"]
            self._epoch_proposal = None
            if rejected_max is not None:
                next_epoch = max(rejected_max, self.promised_epoch) + 1
                self.start_epoch_change(reason=reason, now=now, cold_start=cold_start, forced_epoch=next_epoch)
            else:
                self._last_token_seen_at = now

        if (
            self.status == STATUS_ACTIVE
            and self.monitor == self.node_id
            and self.membership.has_quorum(now)
            and self._epoch_proposal is None
            and self._last_token_seen_at is not None
            and (now - self._last_token_seen_at) >= self.token_timeout
        ):
            self.start_epoch_change(reason="TOKEN_TIMEOUT", now=now)

    def check_epoch(self, msg):
        """Apply §3 epoch rule: ACTIVE node seeing higher epoch (non-exempt) transitions to REJOINING."""
        msg_type = msg.get("type")
        msg_epoch = msg.get("epoch", 0)
        if msg_type in EPOCH_EXEMPT:
            return True
        if self.status == STATUS_ACTIVE and msg_epoch > self.promised_epoch:
            self._enter_rejoining()
            return False
        return True

    def handle_message(self, msg, now=None):
        """Validate and dispatch a fault-protocol message. Returns True if accepted."""
        if now is None:
            now = self.clock()
        if not isinstance(msg, dict) or msg.get("type") not in MESSAGE_TYPES:
            self.host.emit("MESSAGE_DROPPED", {"reason": "invalid_message", "message": msg})
            return False

        if not self.check_epoch(msg):
            return False

        msg_type = msg["type"]
        if msg_type == "HEARTBEAT":
            if msg.get("monitor") is not None:
                self._saw_heartbeat_monitor = True
            self.membership.record_heartbeat(
                msg["from"],
                msg["status"],
                msg["monitor"],
                msg["epoch"],
                msg["state_version"],
                now,
            )
            if self.status == STATUS_ACTIVE:
                reported_mon = msg.get("monitor")
                if reported_mon is not None and reported_mon != self.monitor:
                    agree = sum(
                        1
                        for nid, info in self.membership._peers.items()
                        if self.membership.is_alive(nid, now) and info["monitor"] == reported_mon
                    )
                    if agree >= self.membership.quorum:
                        self._enter_rejoining(now)
                        return True
            self._update_quorum_status(now)
            return True
        if msg_type == "TOKEN_LOST":
            return self._on_token_lost(msg, now)
        if msg_type == "EPOCH_PROPOSE":
            return self._on_epoch_propose(msg, now)
        if msg_type == "EPOCH_VOTE":
            return self._on_epoch_vote(msg, now)
        if msg_type == "ELECTION":
            return self._on_election(msg, now)
        if msg_type == "COORDINATOR":
            return self._on_coordinator(msg, now)
        if msg_type == "JOIN_REQUEST":
            return self._on_join_request(msg, now)
        if msg_type == "STATE_SYNC":
            return self._on_state_sync(msg, now)
        return True

    def on_token_received(self, epoch, seq, now=None):
        """Reset Monitor's TOKEN_TIMEOUT when a valid token is observed."""
        if now is None:
            now = self.clock()
        if self.monitor == self.node_id and epoch == self.promised_epoch:
            self._last_token_seen_at = now

    def report_token_lost(self, seq, skipped, now=None):
        """Handle §5 step 6 when next successor dies before sending TOKEN_ACK."""
        if now is None:
            now = self.clock()
        self.host.discard_token()
        if self.monitor == self.node_id:
            self.start_epoch_change(reason="TOKEN_LOST", now=now)
        elif skipped == self.monitor:
            self._pending_token_lost = {"seq": seq, "skipped": skipped, "epoch": self.promised_epoch}
            self._start_election(now, cold_start=False)
        elif self.monitor is not None:
            self._send("TOKEN_LOST", self.monitor, seq=seq, skipped=skipped)

    def can_write(self, now=None):
        """True iff node is ACTIVE and alive nodes >= quorum."""
        if now is None:
            now = self.clock()
        return self.status == STATUS_ACTIVE and self.membership.has_quorum(now)

    def check_submit(self, now=None):
        """Return None if node can write, or 'NO_QUORUM' otherwise."""
        return None if self.can_write(now) else "NO_QUORUM"

    def snapshot_fields(self, now=None):
        """Return fault-owned fields for RingNode.snapshot()."""
        if now is None:
            now = self.clock()
        return {
            "status": self.status,
            "monitor": self.monitor,
            "epoch": self.promised_epoch,
            "members_alive": self.membership.members_alive(now),
            "can_write": self.can_write(now),
            "ring": list(self.membership.ring),
        }

    # --- §7 Epoch Recovery ---

    def start_epoch_change(self, reason="TOKEN_TIMEOUT", now=None, cold_start=False, forced_epoch=None):
        """Start §7 EPOCH_PROPOSE round."""
        if now is None:
            now = self.clock()
        if self._epoch_proposal is not None:
            return False
        if forced_epoch is not None:
            new_epoch = forced_epoch
        elif cold_start:
            peer_epochs = [info["epoch"] for info in self.membership.heard_peers(now)]
            new_epoch = max([self.promised_epoch] + peer_epochs) + 1
        else:
            new_epoch = self.promised_epoch + 1

        self.promised_epoch = new_epoch
        self.host.persist_protocol(self.promised_epoch, self.monitor)
        self.host.discard_token()
        self.host.reset_max_seq(-1)

        rep = self.host.local_replica()
        self._epoch_proposal = {
            "new_epoch": new_epoch,
            "started_at": now,
            "votes": {
                self.node_id: {
                    "accept": True,
                    "state_version": rep["state_version"],
                    "state": rep["state"],
                    "recent_requests": rep["recent_requests"],
                }
            },
            "rejects": set(),
            "rejected_max": None,
            "cold_start": cold_start,
            "reason": reason,
        }
        for peer in self._peers:
            self._send("EPOCH_PROPOSE", peer, new_epoch=new_epoch)
        return True

    def _on_token_lost(self, msg, now):
        if self.status != STATUS_ACTIVE:
            return False
        if msg["epoch"] < self.promised_epoch:
            self.host.emit("MESSAGE_DROPPED", {"reason": "stale_epoch", "message": msg})
            return False
        if self.monitor != self.node_id:
            if msg["epoch"] == self.promised_epoch:
                self._deferred_token_lost = msg
                return True
            return False
        if self._epoch_proposal is not None:
            return False
        return self.start_epoch_change(reason="TOKEN_LOST", now=now)

    def _on_epoch_propose(self, msg, now):
        new_epoch = msg["new_epoch"]
        if new_epoch > self.promised_epoch:
            self.promised_epoch = new_epoch
            self._set_monitor(msg["from"])
            self.host.persist_protocol(self.promised_epoch, self.monitor)
            self.host.discard_token()
            self.host.reset_max_seq(-1)
            rep = self.host.local_replica()
            self._send(
                "EPOCH_VOTE",
                msg["from"],
                new_epoch=new_epoch,
                accept=True,
                state_version=rep["state_version"],
                state=rep["state"],
                recent_requests=rep["recent_requests"],
            )
            return True

        self._send(
            "EPOCH_VOTE",
            msg["from"],
            new_epoch=new_epoch,
            accept=False,
            promised_epoch=self.promised_epoch,
            state_version=None,
            state=None,
            recent_requests=None,
        )
        return True

    def _on_epoch_vote(self, msg, now):
        proposal = self._epoch_proposal
        if proposal is None:
            if (
                msg.get("accept")
                and msg.get("new_epoch") == self._cold_start_synced_epoch
                and self.status == STATUS_ACTIVE
                and self.monitor == self.node_id
            ):
                rep = self.host.local_replica()
                self._send(
                    "STATE_SYNC",
                    msg["from"],
                    monitor=self.node_id,
                    members=self.membership.members_heard(now),
                    state_version=rep["state_version"],
                    state=rep["state"],
                    recent_requests=rep["recent_requests"],
                )
                return True
            return False
        if msg["new_epoch"] != proposal["new_epoch"]:
            return False

        sender = msg["from"]
        if msg["accept"]:
            proposal["votes"][sender] = {
                "accept": True,
                "state_version": msg["state_version"],
                "state": msg["state"],
                "recent_requests": msg["recent_requests"],
            }
            if len(proposal["votes"]) >= self.membership.quorum:
                best_ver, best_state = pick_latest_state(list(proposal["votes"].values()))
                merged_reqs = merge_recent_requests(
                    [v.get("recent_requests") or [] for v in proposal["votes"].values()],
                    limit=RECENT_REQUESTS_LIMIT,
                )
                new_epoch = proposal["new_epoch"]
                cold_start = proposal["cold_start"]
                voters = [nid for nid in proposal["votes"] if nid != self.node_id]
                self._epoch_proposal = None

                self.host.install_token(
                    epoch=new_epoch,
                    seq=0,
                    holder=self.node_id,
                    monitor=self.node_id,
                    state_version=best_ver,
                    state=best_state,
                    recent_requests=merged_reqs,
                )
                self.host.reset_max_seq(0)
                self._last_token_seen_at = now

                if cold_start:
                    self._cold_start_synced_epoch = new_epoch
                    self._set_status(STATUS_ACTIVE)
                    self._update_quorum_status(now)
                    self._send_heartbeats(now)
                    members = self.membership.members_heard(now)
                    for voter in voters:
                        self._send(
                            "STATE_SYNC",
                            voter,
                            monitor=self.node_id,
                            members=members,
                            state_version=best_ver,
                            state=best_state,
                            recent_requests=merged_reqs,
                        )
            return True

        # Reject vote
        proposal["rejects"].add(sender)
        rejected_epoch = msg.get("promised_epoch", msg.get("epoch", 0))
        if proposal["rejected_max"] is None or rejected_epoch > proposal["rejected_max"]:
            proposal["rejected_max"] = rejected_epoch

        # If remaining possible votes cannot reach quorum, retry immediately
        max_possible = self.membership.n - len(proposal["rejects"])
        if max_possible < self.membership.quorum:
            next_epoch = max(proposal["rejected_max"], self.promised_epoch) + 1
            reason = proposal["reason"]
            cold_start = proposal["cold_start"]
            self._epoch_proposal = None
            self.start_epoch_change(reason=reason, now=now, cold_start=cold_start, forced_epoch=next_epoch)
        return True

    # --- §8 Ring Election ---

    def _start_election(self, now, cold_start=False):
        # ELECTION/COORDINATOR đi qua mọi node còn heartbeat, kể cả SYNCING (mục 9 bước 2):
        # nếu chỉ đi qua node ACTIVE thì node SYNCING phát động bầu cử không bao giờ nhận lại
        # message (TH9: mở lại 1 máy khi cụm còn 2 máy ACTIVE).
        any_status = True
        succ = self.membership.next_alive_successor(self.node_id, now, any_status=any_status)
        if succ is None:
            self._election_in_progress = False
            self._set_monitor(None)
            self._election_retry_after = now + self.election_timeout
            return
        self._election_in_progress = True
        self._election_started_at = now
        self._election_cold_start = cold_start
        self._election_retry_after = None
        self._send("ELECTION", succ, initiator=self.node_id, ids=[self.node_id])

    def _on_election(self, msg, now):
        initiator = msg["initiator"]
        ids = list(msg["ids"])
        any_status = True

        if initiator == self.node_id:
            self._election_in_progress = False
            unique_ids = list(dict.fromkeys(ids))
            if len(unique_ids) >= self.membership.quorum:
                winner = self.membership.max_num_id(unique_ids)
                self._apply_coordinator(winner, unique_ids, now)
                succ = self.membership.next_alive_successor(self.node_id, now, any_status=any_status)
                if succ is not None:
                    self._send("COORDINATOR", succ, monitor=winner, members=unique_ids)
            else:
                self._set_monitor(None)
                self._election_retry_after = now + self.election_timeout
            return True

        if self.node_id in ids:
            # Message đã đi hết vòng mà không về được initiator (initiator đã chết):
            # bỏ, để không chạy vòng mãi. Lượt bầu mới sẽ do node khác phát động.
            return False
        ids.append(self.node_id)
        succ = self.membership.next_alive_successor(self.node_id, now, any_status=any_status)
        if succ is not None:
            self._send("ELECTION", succ, initiator=initiator, ids=ids)
        return True

    def _apply_coordinator(self, new_monitor, members, now):
        self._last_applied_coordinator = (new_monitor, frozenset(members))
        self._election_in_progress = False
        self._election_retry_after = None
        was_cold = self.status in (STATUS_SYNCING, STATUS_REJOINING)
        self._set_monitor(new_monitor)
        self.host.set_token_monitor(new_monitor)

        if self._pending_token_lost is not None:
            pending = self._pending_token_lost
            self._pending_token_lost = None
            if new_monitor == self.node_id:
                self.start_epoch_change(reason="TOKEN_LOST", now=now)
            else:
                self._send("TOKEN_LOST", new_monitor, seq=pending["seq"], skipped=pending["skipped"])
        elif new_monitor == self.node_id:
            if self._deferred_token_lost is not None:
                deferred = self._deferred_token_lost
                self._deferred_token_lost = None
                if deferred["epoch"] == self.promised_epoch and self._epoch_proposal is None:
                    self.start_epoch_change(reason="TOKEN_LOST", now=now)
                    return
            if was_cold:
                self.start_epoch_change(reason="COLD_START", now=now, cold_start=True)
            else:
                self._last_token_seen_at = now

    def _on_coordinator(self, msg, now):
        new_monitor = msg["monitor"]
        members = list(msg["members"])
        coord_key = (new_monitor, frozenset(members))
        if self._last_applied_coordinator == coord_key and self.monitor == new_monitor:
            return True

        any_status = True
        self._apply_coordinator(new_monitor, members, now)
        succ = self.membership.next_alive_successor(self.node_id, now, any_status=any_status)
        if succ is not None:
            self._send("COORDINATOR", succ, monitor=new_monitor, members=members)
        return True

    # --- §9 Join & State Sync ---

    def _on_join_request(self, msg, now):
        if self.status != STATUS_ACTIVE or self.monitor != self.node_id:
            return False
        rep = self.host.local_replica()
        self._send(
            "STATE_SYNC",
            msg["from"],
            monitor=self.monitor,
            members=self.membership.members_alive(now),
            state_version=rep["state_version"],
            state=rep["state"],
            recent_requests=rep["recent_requests"],
        )
        return True

    def _on_state_sync(self, msg, now):
        sync_epoch = msg["epoch"]
        if sync_epoch > self.promised_epoch:
            self.promised_epoch = sync_epoch
        self._set_monitor(msg["monitor"])
        self.host.persist_protocol(self.promised_epoch, self.monitor)
        self.host.reset_max_seq(-1)
        self.host.apply_state_sync(msg["state_version"], msg["state"], msg["recent_requests"])
        self._set_status(STATUS_ACTIVE)
        self._election_in_progress = False
        self._election_retry_after = None
        self.host.on_rejoined(msg["recent_requests"])
        self._update_quorum_status(now)
        self._send_heartbeats(now)
        return True
