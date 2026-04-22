# Distributed Key-Value Store

A Redis-like distributed key-value store that runs across a 3-node cluster with strong consistency, automatic failover, durable persistence, and zero-interruption live backups — all implemented in pure Python with no external dependencies.

---

## Quick Start

```bash
python kvstore.py
```

That's it. No installs needed. The script spins up a simulated 3-node cluster in-process and runs 7 test scenarios automatically.

---

## Architecture Overview

```
┌──────────────────────────────────────────────────┐
│                    CLIENT                        │
│             put(key, value) / get(key)           │
└──────────────────┬───────────────────────────────┘
                   │ (any node accepts requests)
                   ▼
┌──────────────────────────────────────────────────┐
│              LEADER NODE                         │
│  1. Write to WAL (fsync)                         │
│  2. Replicate to all followers                   │
│  3. Wait for quorum ACK (2-of-3)                 │
│  4. Apply to in-memory store                     │
│  5. Return success to client                     │
└───────┬──────────────────────────────┬───────────┘
        │ replicate                    │ replicate
        ▼                              ▼
┌───────────────┐              ┌───────────────┐
│  FOLLOWER 2   │              │  FOLLOWER 3   │
│  WAL + store  │              │  WAL + store  │
└───────────────┘              └───────────────┘
```

### Leader-Follower Model

One node acts as **leader** at all times. All write operations are routed through the leader. If a client sends a write to a follower, the follower transparently forwards it to the current leader.

Reads can be served by the leader (strong consistency, default) or any follower (slightly stale, but higher throughput).

---

## Key Design Decisions

### 1. Quorum Writes (2-of-3)

A write is only acknowledged to the client after **at least 2 nodes** (the leader + 1 follower) have confirmed they've durably written to their WAL. This means:

- The system tolerates **1 node failure** without losing acknowledged data.
- A partitioned minority (1 node) cannot accept writes, preventing split-brain.

**Trade-off:** Higher write latency compared to fire-and-forget replication, but you get a real durability guarantee in return.

### 2. Write-Ahead Log (WAL)

Every accepted write is appended to a file on disk with `fsync` before the ACK is sent. On restart, the node replays its WAL to fully rebuild in-memory state.

```
/tmp/kvstore_wal/
  node1.wal   ← one JSON line per committed entry
  node2.wal
  node3.wal
```

Each WAL entry contains: `{ index, term, key, value, version }`.

**Trade-off:** Each write incurs an `fsync` syscall. This is slower than async writes but means no data loss on crashes — acknowledged writes always survive a power cut.

### 3. Raft-Inspired Leader Election

Leader election uses a simplified Raft voting protocol:

- Nodes use **randomised election timeouts** (1.5×–3× of `HEARTBEAT_TIMEOUT`) to avoid all nodes starting elections simultaneously (split-vote livelock).
- A candidate wins by collecting votes from a majority (2-of-3).
- Votes are granted only if the candidate's log is at least as up-to-date as the voter's log — ensuring the new leader always has the most complete data.
- Each node tracks the current **term** (election epoch). Stale leaders with an old term are automatically demoted.

### 4. All-Peer Replication (not stop-at-quorum)

The leader replicates each write to **all** alive peers, not just enough to reach quorum. This means followers stay in sync continuously rather than lagging behind. When a node recovers from a crash, it only needs to catch up the small number of entries it missed.

**Trade-off:** Slightly higher per-write latency because we wait for responses from all peers (or timeout). The benefit is simpler, faster catch-up on rejoin.

### 5. Logical Clocks (Version Numbers)

Every key carries a monotonically increasing version number. Replication is **idempotent**: a follower only applies an entry if its version is higher than what it already has. This makes it safe to replay WAL entries or retry network messages without corrupting state.

### 6. Copy-on-Write Live Backup

Backup takes a consistent snapshot without stopping writes:

1. Acquire lock → copy in-memory store + record current WAL index → release lock.
2. Writes continue normally (lock is held for microseconds).
3. Collect any WAL entries written *after* the snapshot index (the "WAL tail").
4. Return bundle: `{ snapshot, wal_tail }`.

To restore: apply the snapshot, then replay the WAL tail. Every acknowledged write is captured in either the snapshot or the tail — nothing is lost.

---

## API Reference

### `KVStore(node_id, peer_nodes, network)`

Create a cluster node.

```python
net   = Network()
node1 = KVStore("node1", ["node2", "node3"], net)
```

### `put(key, value) → bool`

Store a key-value pair. Blocks until quorum-acknowledged. Returns `True` on success.

```python
node1.put("user:1", {"name": "Alice", "email": "alice@example.com"})
```

### `get(key, strong=True) → value | None`

Retrieve a value. With `strong=True` (default), reads are served by the leader for linearisable consistency. With `strong=False`, any node can answer (may be slightly stale).

```python
val = node1.get("user:1")           # strong read (leader)
val = node2.get("user:1", strong=False)  # stale read (any node)
```

### `backup() → dict`

Take a live consistent backup of the node's state.

```python
bundle = leader.backup()
# bundle = { "store": {...}, "wal_tail": [...], "snapshot_wal_index": N, ... }
```

### `restore_from_backup(bundle)`

Restore a node from a backup bundle (disaster recovery).

```python
new_node.restore_from_backup(bundle)
```

### `catch_up_from_leader()`

Sync any missed WAL entries after a node recovers from a crash or network partition.

```python
recovered_node.catch_up_from_leader()
```

### `status() → dict`

Diagnostic snapshot: role, term, leader, key count, WAL length.

```python
print(node1.status())
# {'node': 'node1', 'role': 'LEADER', 'term': 3, 'leader': 'node1', 'keys': 5, 'wal_len': 5}
```

---

## Fault Injection (for Testing)

The `Network` class provides helpers to simulate real-world failures:

```python
net = Network()

net.crash("node2")          # node2 stops responding (simulates crash)
net.recover("node2")        # bring node2 back online

net.partition("node3")      # cut node3 off from all peers
net.heal_partition("node3") # restore connectivity

net.set_drop_rate(0.2)      # drop 20% of messages at random
```

---

## Test Scenarios

Running `python kvstore.py` executes all 7 scenarios end-to-end:

| # | Scenario | What it verifies |
|---|---|---|
| 1 | Basic put / get | Core read/write correctness |
| 2 | Replication | Data is present on all 3 nodes after a write |
| 3 | Follower crash | System keeps accepting writes with 2-of-3 quorum |
| 4 | Leader failover | New leader elected; writes resume automatically |
| 5 | Persistence | WAL replay + leader catch-up rebuilds state after restart |
| 6 | Live backup | Snapshot + WAL tail captures all writes; no interruption |
| 7 | Concurrent writes | 4 threads writing simultaneously; no corruption or loss |

---

## Failure Scenarios & How They're Handled

| Scenario | Behaviour |
|---|---|
| **One follower crashes** | Writes continue (quorum still reachable). On recovery, follower replays WAL + calls `catch_up_from_leader()`. |
| **Leader crashes** | Followers detect missed heartbeats → election → new leader in ~1.5–3 s. No acknowledged writes are lost (they were quorum-replicated). |
| **Network partition (minority)** | The 1-node minority cannot reach quorum and stops accepting writes. The 2-node majority continues normally. On heal, the minority node catches up. |
| **Two nodes crash simultaneously** | Quorum is lost. The surviving node rejects writes and waits. Writes resume when a second node recovers. |
| **Slow node** | Leader waits for a response but continues if quorum is already reached. Slow node stays in sync via normal heartbeat replication. |
| **Duplicate / replayed messages** | Version numbers make all replication idempotent — replaying an old message never downgrades data. |

---

## Tradeoffs Summary

| Dimension | This Design | Alternative |
|---|---|---|
| **Consistency** | Strong (linearisable reads from leader) | Eventual (read from any replica) |
| **Availability** | Degrades gracefully; stops writes if majority is lost | Always available (but risks conflicts) |
| **Write latency** | Higher (synchronous quorum + fsync) | Lower (async replication) |
| **Read throughput** | Limited (all strong reads hit leader) | Higher (reads spread across followers) |
| **Recovery complexity** | Simple (WAL replay + catch-up) | Complex (conflict resolution needed) |

---

## Configuration

At the top of `kvstore.py`:

```python
HEARTBEAT_INTERVAL = 0.5   # seconds between leader heartbeats
HEARTBEAT_TIMEOUT  = 1.5   # seconds before followers suspect leader is dead
QUORUM             = 2     # minimum ACKs required (majority of 3)
WAL_DIR = "/tmp/kvstore_wal"  # directory for on-disk WAL files
```

For a production-like setup, you'd increase `HEARTBEAT_TIMEOUT` to tolerate slower networks and set `WAL_DIR` to a dedicated disk partition.

---

## Extending the Design

Some natural next steps discussed in the follow-up interview:

- **Sharding / consistent hashing** — distribute different key ranges to different leader nodes to remove the single-writer bottleneck.
- **Follower reads with version check** — allow reads from followers when their version matches the leader's, reducing leader load.
- **Batched replication** — group multiple writes into one network round-trip to improve throughput.
- **TTL / eviction policies** — add expiry metadata to WAL entries.
- **Multi-region replication** — cross-datacenter follower nodes with asynchronous replication and configurable consistency levels per read.
- **Observability** — expose `status()` as an HTTP endpoint; emit metrics for replication lag, election count, WAL growth rate.
