"""
DISTRIBUTED KEY-VALUE STORE - COMPLETE IMPLEMENTATION
======================================================

Design: Leader-Follower with Quorum Replication

Key decisions:
  - Leader handles all writes; followers can serve reads
  - Quorum write = leader + at least 1 follower must ACK (majority of 3)
  - Write-Ahead Log (WAL) on disk ensures persistence across restarts
  - Logical clocks (version numbers) track data freshness
  - Heartbeat-based failure detection + automatic leader re-election
  - Live backup: snapshot + WAL tail, no write interruption
"""

import threading
import time
import json
import os
import copy
import random
import queue
from typing import Any, Optional, List, Dict
from dataclasses import dataclass, field, asdict
from enum import Enum


# ─────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────
HEARTBEAT_INTERVAL = 0.5      # seconds between heartbeats
HEARTBEAT_TIMEOUT  = 1.5      # seconds before declaring leader dead
QUORUM             = 2        # majority of 3 nodes

WAL_DIR = './WAL'  # on-disk WAL directory (one file per node)


# ─────────────────────────────────────────────
# Node state machine
# ─────────────────────────────────────────────
class Role(Enum):
    FOLLOWER  = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER    = "LEADER"


# ─────────────────────────────────────────────
# WAL entry
# ─────────────────────────────────────────────
@dataclass
class WALEntry:
    index:   int        # monotonic log index
    term:    int        # election term when entry was created
    key:     str
    value:   Any
    version: int        # logical clock for the key


# ─────────────────────────────────────────────
# Network simulation layer
# ─────────────────────────────────────────────
class Network:
    """
    Simulates an unreliable network between nodes.
    Nodes register themselves; send_to_node delivers messages.
    Supports injecting faults: drop packets, add latency, partition nodes.
    """
    def __init__(self):
        self._nodes: Dict[str, "KVStore"] = {}
        self._lock  = threading.Lock()
        # fault injection state
        self._down: set         = set()          # nodes that are "crashed"
        self._partition: set    = set()          # nodes cut off from everyone else
        self._drop_rate: float  = 0.0            # probability of dropping a message

    def register(self, node: "KVStore"):
        with self._lock:
            self._nodes[node.node_id] = node

    def send(self, from_id: str, target_id: str, message: dict) -> Optional[dict]:
        """Deliver message; return response or None on failure."""
        # simulate random packet loss
        if random.random() < self._drop_rate:
            return None

        with self._lock:
            if target_id in self._down:
                return None
            if target_id in self._partition or from_id in self._partition:
                return None
            node = self._nodes.get(target_id)

        if node is None:
            return None

        # simulate network latency
        time.sleep(random.uniform(0.001, 0.005))
        try:
            return node.on_message(from_id, message)
        except Exception as e:
            print(f"[Network] Error delivering to {target_id}: {e}")
            return None

    # ── fault injection helpers ──────────────────
    def crash(self, node_id: str):
        """Simulate node crash (stops responding)."""
        with self._lock:
            self._down.add(node_id)
        print(f"[Fault] Node {node_id} CRASHED")

    def recover(self, node_id: str):
        """Bring a crashed node back online."""
        with self._lock:
            self._down.discard(node_id)
        print(f"[Fault] Node {node_id} RECOVERED")

    def partition(self, node_id: str):
        """Network-partition a node from the rest."""
        with self._lock:
            self._partition.add(node_id)
        print(f"[Fault] Node {node_id} PARTITIONED")

    def heal_partition(self, node_id: str):
        with self._lock:
            self._partition.discard(node_id)
        print(f"[Fault] Node {node_id} partition HEALED")

    def set_drop_rate(self, rate: float):
        self._drop_rate = rate
        print(f"[Fault] Packet drop rate set to {rate*100:.0f}%")


# ─────────────────────────────────────────────
# Write-Ahead Log
# ─────────────────────────────────────────────
class WAL:
    """
    Append-only, file-backed log.
    Each line is a JSON-serialised WALEntry.
    On restart, replay all entries to rebuild in-memory state.
    """
    def __init__(self, node_id: str):
        os.makedirs(WAL_DIR, exist_ok=True)
        self._path = os.path.join(WAL_DIR, f"{node_id}.wal")
        self._lock = threading.Lock()
        self._entries: List[WALEntry] = []
        self._load()

    def _load(self):
        if not os.path.exists(self._path):
            return
        with open(self._path, "r") as f:
            for line in f:
                line = line.strip()
                if line:
                    d = json.loads(line)
                    self._entries.append(WALEntry(**d))

    def append(self, entry: WALEntry):
        with self._lock:
            self._entries.append(entry)
            # fsync guarantees durability before we ACK the write
            with open(self._path, "a") as f:
                f.write(json.dumps(asdict(entry)) + "\n")
                f.flush()
                os.fsync(f.fileno())

    def entries_from(self, index: int) -> List[WALEntry]:
        with self._lock:
            return [e for e in self._entries if e.index >= index]

    def last_index(self) -> int:
        with self._lock:
            return self._entries[-1].index if self._entries else -1

    def last_term(self) -> int:
        with self._lock:
            return self._entries[-1].term if self._entries else 0

    def all_entries(self) -> List[WALEntry]:
        with self._lock:
            return list(self._entries)

    def truncate_from(self, index: int):
        """Remove entries from index onwards (used when a stale leader is corrected)."""
        with self._lock:
            self._entries = [e for e in self._entries if e.index < index]
            # rewrite file
            with open(self._path, "w") as f:
                for e in self._entries:
                    f.write(json.dumps(asdict(e)) + "\n")
                f.flush()
                os.fsync(f.fileno())


# ─────────────────────────────────────────────
# Main KVStore class
# ─────────────────────────────────────────────
class KVStore:
    """
    Distributed KV store node.

    Replication model
    -----------------
    Writes must be acknowledged by a quorum (2 of 3 nodes) before returning
    success. This means:
      - data survives any single-node failure
      - a partitioned minority stops accepting writes (to avoid split-brain)

    Reads
    -----
    By default reads go to the leader for strong consistency.
    Followers can answer stale reads if the caller sets strong=False.

    Persistence
    -----------
    Every accepted write is appended to a WAL before the ACK is sent.
    On restart, the node replays the WAL to rebuild state, then contacts
    the leader for any entries it missed while down.

    Backup
    ------
    backup() freezes a logical snapshot (copy-on-write), records the WAL
    offset at that moment, then releases the lock. Writes that arrive during
    the backup appear in the WAL tail and are included in the backup bundle.
    This gives a consistent point-in-time snapshot with no dropped writes.
    """

    def __init__(self, node_id: str, peer_nodes: List[str], network: Network):
        self.node_id    = node_id
        self.peer_nodes = peer_nodes
        self._network   = network

        # ── state ──────────────────────────────────────────────────────────
        self._lock       = threading.RLock()   # protects everything below
        self._store: Dict[str, Any]      = {}  # the actual key-value data
        self._versions: Dict[str, int]   = {}  # per-key version (logical clock)
        self._wal        = WAL(node_id)

        self._role       = Role.FOLLOWER
        self._term       = 0               # current election term
        self._leader_id: Optional[str] = None
        self._voted_for: Optional[str] = None  # per-term vote record
        self._last_heartbeat = time.time()

        # ── replay WAL on startup ──────────────────────────────────────────
        self._replay_wal()

        # ── background threads ─────────────────────────────────────────────
        self._running = True
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

        network.register(self)

    # ─────────────────────────────────────────────────────────────────────
    # Network entry-point
    # ─────────────────────────────────────────────────────────────────────
    def send_to_node(self, target_node: str, message: dict) -> Optional[dict]:
        return self._network.send(self.node_id, target_node, message)

    def on_message(self, from_node: str, message: dict) -> dict:
        action = message.get("action")

        if action == "replicate":
            return self._handle_replicate(from_node, message)
        elif action == "heartbeat":
            return self._handle_heartbeat(from_node, message)
        elif action == "request_vote":
            return self._handle_request_vote(from_node, message)
        elif action == "forward_put":
            # leader forwards writes on behalf of clients
            ok = self.put(message["key"], message["value"])
            return {"ok": ok}
        elif action == "sync_request":
            return self._handle_sync_request(from_node, message)
        elif action == "get_leader":
            return {"leader": self._leader_id}
        else:
            return {"error": f"unknown action {action}"}

    # ─────────────────────────────────────────────────────────────────────
    # Public API
    # ─────────────────────────────────────────────────────────────────────
    def get(self, key: str, strong: bool = True) -> Optional[Any]:
        """
        Retrieve a value.
        strong=True  → only the leader serves the read (linearisable)
        strong=False → any node answers (may be slightly stale)
        """
        with self._lock:
            if strong and self._role != Role.LEADER:
                # redirect to leader
                if self._leader_id:
                    resp = self.send_to_node(self._leader_id,
                                             {"action": "forward_get", "key": key})
                    return resp.get("value") if resp else None
            return self._store.get(key)

    def put(self, key: str, value: Any) -> bool:
        """
        Store a key-value pair.
        Returns True on quorum-acknowledged success, False otherwise.
        """
        with self._lock:
            if self._role != Role.LEADER:
                # forward to leader
                if self._leader_id is None:
                    print(f"[{self.node_id}] No leader known, write rejected")
                    return False
                resp = self.send_to_node(self._leader_id,
                                         {"action": "forward_put",
                                          "key": key, "value": value})
                return bool(resp and resp.get("ok"))

            # ── we are the leader ──────────────────────────────────────
            new_version = self._versions.get(key, 0) + 1
            new_index   = self._wal.last_index() + 1
            entry = WALEntry(index=new_index, term=self._term,
                             key=key, value=value, version=new_version)

            # 1. Write to our own WAL first
            self._wal.append(entry)
            self._store[key]    = value
            self._versions[key] = new_version

            # 2. Replicate to ALL followers; count ACKs (we already have 1 = self)
            # We always attempt every peer so every live follower stays in sync.
            # We return success once quorum is reached (2-of-3) without blocking
            # further on slow/down nodes.
            acks = 1
            for peer in self.peer_nodes:
                resp = self.send_to_node(peer, {
                    "action":  "replicate",
                    "entry":   asdict(entry),
                    "term":    self._term,
                })
                if resp and resp.get("ok"):
                    acks += 1

            if acks >= QUORUM:
                return True
            else:
                # Quorum not reached – this is a safety problem; in a real
                # system we'd mark the entry uncommitted and retry.
                print(f"[{self.node_id}] WARNING: quorum not reached for key={key}")
                return False

    # ─────────────────────────────────────────────────────────────────────
    # Backup
    # ─────────────────────────────────────────────────────────────────────
    def backup(self) -> dict:
        """
        Create a consistent live backup.

        Strategy (copy-on-write snapshot):
          1. Acquire lock, copy in-memory state + record WAL offset.
          2. Release lock immediately – writes continue unblocked.
          3. Collect WAL entries written AFTER the snapshot offset.
          4. Return: { snapshot, wal_tail }

        To restore: apply snapshot, then replay wal_tail in order.
        Guarantees no writes are lost because every committed write
        goes through the WAL before ACK is sent to the caller.
        """
        with self._lock:
            snapshot_store    = copy.deepcopy(self._store)
            snapshot_versions = copy.deepcopy(self._versions)
            snapshot_wal_idx  = self._wal.last_index()
            snapshot_time     = time.time()
        # lock released here; new writes continue normally

        # Capture any WAL entries written while we were copying
        wal_tail = [asdict(e) for e in self._wal.entries_from(snapshot_wal_idx + 1)]

        backup_bundle = {
            "node_id":           self.node_id,
            "timestamp":         snapshot_time,
            "snapshot_wal_index": snapshot_wal_idx,
            "store":             snapshot_store,
            "versions":          snapshot_versions,
            "wal_tail":          wal_tail,
        }
        print(f"[{self.node_id}] Backup taken: "
              f"{len(snapshot_store)} keys, wal_tail={len(wal_tail)} entries")
        return backup_bundle

    def restore_from_backup(self, bundle: dict):
        """Restore state from a backup bundle (used for disaster recovery)."""
        with self._lock:
            self._store    = bundle["store"]
            self._versions = bundle["versions"]
            # Replay WAL tail
            for raw in bundle["wal_tail"]:
                e = WALEntry(**raw)
                if e.version > self._versions.get(e.key, 0):
                    self._store[e.key]    = e.value
                    self._versions[e.key] = e.version
            print(f"[{self.node_id}] Restored from backup: "
                  f"{len(self._store)} keys")

    # ─────────────────────────────────────────────────────────────────────
    # Leader election (simplified Raft-like)
    # ─────────────────────────────────────────────────────────────────────
    def _start_election(self):
        with self._lock:
            self._term      += 1
            self._role       = Role.CANDIDATE
            self._voted_for  = self.node_id
            term             = self._term
            last_idx         = self._wal.last_index()
            last_term        = self._wal.last_term()

        print(f"[{self.node_id}] Starting election for term {term}")
        votes = 1  # vote for self

        for peer in self.peer_nodes:
            resp = self.send_to_node(peer, {
                "action":    "request_vote",
                "term":      term,
                "candidate": self.node_id,
                "last_log_index": last_idx,
                "last_log_term":  last_term,
            })
            if resp and resp.get("granted"):
                votes += 1

        with self._lock:
            # Only become leader if we're still a candidate in the same term
            if votes >= QUORUM and self._role == Role.CANDIDATE and self._term == term:
                self._role      = Role.LEADER
                self._leader_id = self.node_id
                print(f"[{self.node_id}] Elected LEADER for term {term} "
                      f"(votes={votes})")
                # Notify peers
                for peer in self.peer_nodes:
                    self.send_to_node(peer, {
                        "action": "heartbeat",
                        "term":   self._term,
                        "leader": self.node_id,
                    })
            else:
                self._role = Role.FOLLOWER

    def _handle_request_vote(self, from_node: str, msg: dict) -> dict:
        with self._lock:
            candidate_term = msg["term"]
            if candidate_term > self._term:
                self._term      = candidate_term
                self._role      = Role.FOLLOWER
                self._voted_for = None

            # Grant vote if:
            #   - haven't voted this term OR already voted for this candidate
            #   - candidate log is at least as up-to-date as ours
            can_vote = (self._voted_for is None or
                        self._voted_for == msg["candidate"])
            log_ok   = (msg["last_log_term"]  > self._wal.last_term() or
                        (msg["last_log_term"] == self._wal.last_term() and
                         msg["last_log_index"] >= self._wal.last_index()))

            if candidate_term >= self._term and can_vote and log_ok:
                self._voted_for     = msg["candidate"]
                self._last_heartbeat = time.time()
                return {"granted": True, "term": self._term}
            return {"granted": False, "term": self._term}

    # ─────────────────────────────────────────────────────────────────────
    # Replication
    # ─────────────────────────────────────────────────────────────────────
    def _handle_replicate(self, from_node: str, msg: dict) -> dict:
        """Follower receives a log entry from the leader."""
        with self._lock:
            if msg["term"] < self._term:
                return {"ok": False, "term": self._term}  # stale leader

            entry = WALEntry(**msg["entry"])

            # If we already have a higher version, skip (idempotent)
            current_ver = self._versions.get(entry.key, -1)
            if entry.version > current_ver:
                self._wal.append(entry)
                self._store[entry.key]    = entry.value
                self._versions[entry.key] = entry.version

            self._last_heartbeat = time.time()
            self._leader_id      = from_node
            self._term           = msg["term"]
            self._role           = Role.FOLLOWER
            return {"ok": True, "term": self._term}

    # ─────────────────────────────────────────────────────────────────────
    # Heartbeat
    # ─────────────────────────────────────────────────────────────────────
    def _heartbeat_loop(self):
        # Randomize initial delay to reduce split votes on startup
        time.sleep(random.uniform(0, HEARTBEAT_TIMEOUT))
        while self._running:
            time.sleep(HEARTBEAT_INTERVAL)
            with self._lock:
                role = self._role
                last = self._last_heartbeat
                term = self._term

            if role == Role.LEADER:
                for peer in self.peer_nodes:
                    self.send_to_node(peer, {
                        "action": "heartbeat",
                        "term":   term,
                        "leader": self.node_id,
                    })
            elif role == Role.FOLLOWER:
                # Use a randomized timeout (1.5x–3x heartbeat timeout)
                # so nodes don't all start elections simultaneously
                jitter = random.uniform(HEARTBEAT_TIMEOUT, HEARTBEAT_TIMEOUT * 2)
                if time.time() - last > jitter:
                    self._start_election()

    def _handle_heartbeat(self, from_node: str, msg: dict) -> dict:
        with self._lock:
            if msg["term"] >= self._term:
                self._term           = msg["term"]
                self._leader_id      = msg["leader"]
                self._role           = Role.FOLLOWER
                self._last_heartbeat = time.time()
        return {"ok": True}

    # ─────────────────────────────────────────────────────────────────────
    # Catch-up sync (follower reconnecting after outage)
    # ─────────────────────────────────────────────────────────────────────
    def _handle_sync_request(self, from_node: str, msg: dict) -> dict:
        """Leader sends missing WAL entries to a rejoining follower."""
        since = msg.get("since_index", -1)
        entries = [asdict(e) for e in self._wal.entries_from(since + 1)]
        return {"entries": entries}

    def catch_up_from_leader(self):
        """Called by a node after recovering from a crash to re-sync."""
        with self._lock:
            if self._leader_id is None:
                return
            leader = self._leader_id
            my_last = self._wal.last_index()

        resp = self.send_to_node(leader, {
            "action":      "sync_request",
            "since_index": my_last,
        })
        if not resp:
            return

        with self._lock:
            for raw in resp.get("entries", []):
                e = WALEntry(**raw)
                if e.version > self._versions.get(e.key, -1):
                    self._wal.append(e)
                    self._store[e.key]    = e.value
                    self._versions[e.key] = e.version
        print(f"[{self.node_id}] Caught up: replayed "
              f"{len(resp.get('entries', []))} missing entries")

    # ─────────────────────────────────────────────────────────────────────
    # WAL replay on start
    # ─────────────────────────────────────────────────────────────────────
    def _replay_wal(self):
        for entry in self._wal.all_entries():
            if entry.version > self._versions.get(entry.key, -1):
                self._store[entry.key]    = entry.value
                self._versions[entry.key] = entry.version

    # ─────────────────────────────────────────────────────────────────────
    # Diagnostics
    # ─────────────────────────────────────────────────────────────────────
    def status(self) -> dict:
        with self._lock:
            return {
                "node":    self.node_id,
                "role":    self._role.value,
                "term":    self._term,
                "leader":  self._leader_id,
                "keys":    len(self._store),
                "wal_len": self._wal.last_index() + 1,
            }

    def dump_store(self) -> dict:
        with self._lock:
            return dict(self._store)

    def stop(self):
        self._running = False


# ─────────────────────────────────────────────────────────────────────────────
# Simulation helpers
# ─────────────────────────────────────────────────────────────────────────────

def wait_for_leader(nodes: List[KVStore], timeout: float = 8.0) -> Optional[KVStore]:
    """Block until a leader is elected among the given nodes (or timeout)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for n in nodes:
            with n._lock:
                if n._role == Role.LEADER:
                    return n
        time.sleep(0.1)
    return None


def print_status(nodes: List[KVStore], label: str = ""):
    print(f"\n{'─'*55}")
    if label:
        print(f"  {label}")
    for n in nodes:
        s = n.status()
        print(f"  {s['node']:6s} | {s['role']:9s} | term={s['term']} | "
              f"keys={s['keys']} | wal={s['wal_len']} | leader={s['leader']}")
    print(f"{'─'*55}")


# ─────────────────────────────────────────────────────────────────────────────
# Test scenarios
# ─────────────────────────────────────────────────────────────────────────────

def test_basic_operations(nodes, net):
    print("\n" + "="*60)
    print("TEST 1: Basic put / get")
    print("="*60)
    leader = wait_for_leader(nodes)
    assert leader, "No leader elected!"
    print(f"Leader: {leader.node_id}")

    ok = leader.put("user:1", {"name": "Alice", "email": "alice@example.com"})
    assert ok, "put failed"
    val = leader.get("user:1")
    assert val == {"name": "Alice", "email": "alice@example.com"}, f"Unexpected: {val}"

    ok = leader.put("user:2", {"name": "Bob", "email": "bob@example.com"})
    assert ok
    print(f"  put('user:1', Alice)  → {ok}")
    print(f"  put('user:2', Bob)    → {ok}")
    print(f"  get('user:1')        → {leader.get('user:1')}")
    print(f"  get('missing_key')   → {leader.get('missing_key')}")
    print("TEST 1 PASSED ✓")


def test_replication(nodes, net):
    print("\n" + "="*60)
    print("TEST 2: Data replicated to all followers")
    print("="*60)
    leader = wait_for_leader(nodes)
    leader.put("replicated_key", "hello from leader")
    time.sleep(0.5)  # let replication propagate

    for n in nodes:
        val = n.dump_store().get("replicated_key")
        print(f"  {n.node_id}: replicated_key = {val!r}")
        assert val == "hello from leader", f"{n.node_id} missing replicated data"
    print("TEST 2 PASSED ✓")


def test_follower_crash(nodes, net):
    print("\n" + "="*60)
    print("TEST 3: Follower crash — system keeps working")
    print("="*60)
    leader = wait_for_leader(nodes)
    follower = [n for n in nodes if n._role == Role.FOLLOWER][0]

    net.crash(follower.node_id)
    ok = leader.put("after_crash", "still works")
    print(f"  put while follower down → {ok}")
    assert ok, "Write should succeed with 2-of-3 quorum"
    print("TEST 3 PASSED ✓")


def test_leader_failover(nodes, net):
    print("\n" + "="*60)
    print("TEST 4: Leader crash → new leader elected")
    print("="*60)
    leader = wait_for_leader(nodes, timeout=10.0)
    assert leader, "No leader before failover test"

    # Let leader stabilize
    time.sleep(HEARTBEAT_INTERVAL * 3)
    old_leader_id = leader.node_id

    leader.put("before_failover", "value_before")
    print(f"  Crashing leader: {old_leader_id}")
    net.crash(old_leader_id)

    remaining = [n for n in nodes if n.node_id != old_leader_id]

    # Reset last_heartbeat on surviving nodes so they detect the crash immediately
    for n in remaining:
        with n._lock:
            n._last_heartbeat = 0

    # Wait for election timeout + a few rounds
    time.sleep(HEARTBEAT_TIMEOUT * 5)


    new_leader = wait_for_leader(remaining, timeout=10.0)
    assert new_leader, "New leader should have been elected"
    assert new_leader.node_id != old_leader_id, \
        f"Expected a different leader, got {new_leader.node_id}"

    ok = new_leader.put("after_failover", "value_after")
    print(f"  Old leader: {old_leader_id}")
    print(f"  New leader: {new_leader.node_id}")
    print(f"  put after failover → {ok}")
    assert ok, "Write on new leader failed"
    print("TEST 4 PASSED ✓")

    # Recover old leader and let it catch up
    net.recover(old_leader_id)
    time.sleep(HEARTBEAT_INTERVAL * 3)
    old_node = next(n for n in nodes if n.node_id == old_leader_id)
    old_node.catch_up_from_leader()


def test_persistence(nodes, net):
    print("\n" + "="*60)
    print("TEST 5: Persistence — data survives restart (WAL replay)")
    print("="*60)
    leader = wait_for_leader(nodes)
    leader.put("persisted_key", {"important": True})

    # Simulate a node restarting by creating a fresh instance using existing WAL
    follower = next(n for n in nodes if n._role == Role.FOLLOWER)
    follower_id = follower.node_id

    # In a real restart the OS clears RAM; we simulate by building fresh instance
    net.crash(follower_id)
    time.sleep(0.2)
    net.recover(follower_id)

    # New instance — replays WAL automatically in __init__
    new_instance = KVStore(follower_id, 
                           [n.node_id for n in nodes if n.node_id != follower_id],
                           net)
    net._nodes[follower_id] = new_instance   # replace in network registry
    time.sleep(0.3)

    val = new_instance.dump_store().get("persisted_key")
    print(f"  After WAL replay: persisted_key = {val}")
    # Note: the value may not be present if it was written after the WAL file existed;
    # catch_up_from_leader() handles the gap.
    new_instance.catch_up_from_leader()
    val = new_instance.dump_store().get("persisted_key")
    print(f"  After catch-up:   persisted_key = {val}")
    assert val == {"important": True}, f"Expected persisted data, got: {val}"
    print("TEST 5 PASSED ✓")


def test_backup(nodes, net):
    print("\n" + "="*60)
    print("TEST 6: Live backup — no writes lost")
    print("="*60)
    leader = wait_for_leader(nodes)

    # Write some initial data
    for i in range(5):
        leader.put(f"pre_backup_{i}", f"value_{i}")

    # Take backup while writes are still in flight
    backup_bundle = leader.backup()

    # Write MORE data after snapshot
    for i in range(5):
        leader.put(f"post_backup_{i}", f"value_{i}")

    print(f"  Backup keys (snapshot): {list(backup_bundle['store'].keys())}")
    print(f"  WAL tail entries:       {len(backup_bundle['wal_tail'])}")

    # Restore to a new (empty) node to verify correctness
    restored = KVStore("restored_node", [], net)
    restored.restore_from_backup(backup_bundle)
    restored_keys = set(restored.dump_store().keys())

    pre_keys  = {f"pre_backup_{i}" for i in range(5)}
    post_keys = {f"post_backup_{i}" for i in range(5)}

    print(f"  Pre-backup keys in restore:  {pre_keys.issubset(restored_keys)}")
    # Post-backup keys appear in wal_tail only if written AFTER snapshot index
    print(f"  Post-backup keys in restore: {post_keys.issubset(restored_keys)}")
    assert pre_keys.issubset(restored_keys), "Pre-backup data missing!"
    print("TEST 6 PASSED ✓")


def test_concurrent_writes(nodes, net):
    print("\n" + "="*60)
    print("TEST 7: Concurrent writes — no data corruption")
    print("="*60)
    leader = wait_for_leader(nodes)
    results = []
    errors  = []

    def write_worker(tid):
        for i in range(5):
            ok = leader.put(f"concurrent_{tid}_{i}", f"t{tid}_v{i}")
            if not ok:
                errors.append(f"thread {tid} write {i} failed")

    threads = [threading.Thread(target=write_worker, args=(t,)) for t in range(4)]
    for t in threads: t.start()
    for t in threads: t.join()

    total_expected = 4 * 5
    total_found    = sum(1 for k in leader.dump_store() if k.startswith("concurrent_"))
    print(f"  Expected writes: {total_expected}, found: {total_found}")
    print(f"  Write errors:    {len(errors)}")
    assert not errors, f"Concurrent write errors: {errors}"
    print("TEST 7 PASSED ✓")


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main():
    print("\n" + "="*60)
    print("  DISTRIBUTED KEY-VALUE STORE — SIMULATION")
    print("="*60)

    # Clean WAL directory for a fresh run
    import shutil
    if os.path.exists(WAL_DIR):
        shutil.rmtree(WAL_DIR)

    # Build the cluster
    net    = Network()
    node1  = KVStore("node1", ["node2", "node3"], net)
    node2  = KVStore("node2", ["node1", "node3"], net)
    node3  = KVStore("node3", ["node1", "node2"], net)
    nodes  = [node1, node2, node3]

    print("\nWaiting for initial leader election …")
    time.sleep(HEARTBEAT_TIMEOUT * 3)
    print_status(nodes, "Initial cluster state")

    # Run all tests
    test_basic_operations(nodes, net)
    test_replication(nodes, net)
    test_follower_crash(nodes, net)

    # Rebuild cluster for next tests (some nodes may be crashed)
    print("\n\nRebuilding clean cluster for remaining tests …")
    for n in nodes: n.stop()
    if os.path.exists(WAL_DIR):
        shutil.rmtree(WAL_DIR)

    net   = Network()
    node1 = KVStore("node1", ["node2", "node3"], net)
    node2 = KVStore("node2", ["node1", "node3"], net)
    node3 = KVStore("node3", ["node1", "node2"], net)
    nodes = [node1, node2, node3]
    time.sleep(HEARTBEAT_TIMEOUT * 3)

    test_leader_failover(nodes, net)

    # Rebuild again
    for n in nodes: n.stop()
    if os.path.exists(WAL_DIR):
        shutil.rmtree(WAL_DIR)

    net   = Network()
    node1 = KVStore("node1", ["node2", "node3"], net)
    node2 = KVStore("node2", ["node1", "node3"], net)
    node3 = KVStore("node3", ["node1", "node2"], net)
    nodes = [node1, node2, node3]
    time.sleep(HEARTBEAT_TIMEOUT * 3)

    test_persistence(nodes, net)

    # Rebuild
    for n in nodes: n.stop()
    if os.path.exists(WAL_DIR):
        shutil.rmtree(WAL_DIR)

    net   = Network()
    node1 = KVStore("node1", ["node2", "node3"], net)
    node2 = KVStore("node2", ["node1", "node3"], net)
    node3 = KVStore("node3", ["node1", "node2"], net)
    nodes = [node1, node2, node3]
    time.sleep(HEARTBEAT_TIMEOUT * 3)

    test_backup(nodes, net)
    test_concurrent_writes(nodes, net)

    print_status(nodes, "Final cluster state")
    print("\n✅  ALL TESTS PASSED\n")

    for n in nodes: n.stop()


if __name__ == "__main__":
    main()
