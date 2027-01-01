# Distributed Key Value Store
- Labs are from 6.824 MIT OCW.
- Architecutre
![Architecture](6.824.png)

## Lab 1: MapReduce

A fault-tolerant, distributed MapReduce coordinator and worker framework built with Go.

### Overview
- **Coordinator** (`src/mr/coordinator.go`): Manages task state, schedules `map` and `reduce` tasks in two phases, tracks task timeouts, and signals workers to exit once the job completes.
- **Workers** (`src/mr/worker.go`): Stateless processes that repeatedly pull tasks from the coordinator (`GetTask`), execute the `map` or `reduce` function, write output files atomically, and report completion (`CompleteTask`).

### Workflow
1. **Map phase:** Each worker reads an input file, runs `Map()`, hash-partitions keys (`ihash(key) % nReduce`), and writes intermediate JSON files (`mr-<map>-<partition>`).
2. **Reduce phase:** Once all map tasks finish, the coordinator generates reduce tasks. Each worker reads all intermediate files for its partition, sorts by key, runs `Reduce()`, and writes `mr-out-<task>`.
3. **Exit:** Once all map and reduce tasks complete, workers receive an `exit` task and terminate.

### Concurrency & Coordination
The coordinator handles concurrent RPC requests (`net/http`) and a background timeout monitor using three thread-safe primitives:
- **`SafeHeap`** (`src/mr/pq.go`): A thread-safe min-heap (`sync.RWMutex`) used for waiting tasks in `IdleQ` and in-progress tasks `ProcessPQ`.
- **`SafeMap`** (`src/mr/safe_map.go`): A thread-safe map (`sync.RWMutex`) tracking intermediate file paths per reduce partition.
- **`SafeCounter`** (`src/mr/safe_counter.go`): A `sync.Cond`-backed counter for phase synchronization:
  - `Wait()` puts idle workers to sleep when no tasks are available.
  - `Broadcast()` wakes all waiting workers when all map tasks finish (reduce ready) and when all reduce tasks finish (exit).
  - `Signal()` wakes one waiting worker when a timed-out task is requeued.

### Fault Tolerance
- **Straggler/crash recovery:** A background goroutine polls every 100 ms and requeues any task that runs longer than 10 seconds.
- **Late completion protection:** Completed RPCs whose `WorkerID` no longer matches the task's currently assigned worker are ignored.
- **Atomic file writes:** Workers write to temporary files (`os.CreateTemp`) and atomically rename them (`os.Rename`) so crashes never leave partial output files.

## Lab 2: Raft Consensus
An implementation of the Raft consensus protocol (`src/raft/raft.go`) covering leader election, log replication, persistence, and log compaction via snapshots.

### Leader Election (2A)
- **Roles & timeouts:** Servers operate as `FOLLOWER`, `CANDIDATE`, or `LEADER` with randomized election timeouts (`500–800 ms`) and a `100 ms` heartbeat interval.
- **Concurrent voting:** When an election timeout fires, a candidate increments its term and sends concurrent `RequestVote` RPCs coordinated with `context.WithCancel` and `sync.WaitGroup`. The remaining requests are cancelled once the election concludes.
- **Up-to-date check:** Voters grant at most one vote per term and reject candidates whose log is less up-to-date. Candidate who has smaller `LastLogTerm` and `LastLogIndex` is less up-to-date.

### Log Replication and Commits (2B)
- **Batched replication:** Leaders append commands via `Start()` and replicate log entries in batches by `AppendEntries`. Late RPC replies are ignored after term or role changes.
- **Fast backtracking:** When logs mismatch,`AppendEntries` replies include `ConflictMeta` (`Term`, `Index`, `Length`) so leaders can jump `nextIndex` backward quickly instead of decreasing one entry at a time.
- **Commit & apply:** Leaders advance `commitIndex` for current-term entries which are replicated on a majority. Newly committed entries are copied out and delivered in order over `applyCh`.

### Persistence (2C)
- Uses `labgob` to encode and restore `CurrentTerm`, `VoteFor`, `Logs`, `LastIncludedIndex`, and `LastIncludedTerm` across restarts.
- Persists state on term changes, votes, new log appends, and step-downs.

### Log Compaction & Snapshots (2D)
- **Logical indexing:** Maintains a dummy entry at `Logs[0]` and maps logical log indices using `LastIncludedIndex` as an offset.
- **`Snapshot`:** Discards entries up through the snapshot index, saves remaining entries in the new slice, and atomically saves Raft state and snapshot data with `SaveStateAndSnapshot`.
- **`InstallSnapshot`:** When a follower lags behind `LastIncludedIndex`, the leader sends a snapshot directly instead of `AppendEntries`, and the follower restores state and forwards the snapshot on `applyCh`.
- **Restart recovery:** On startup `Make`, servers reload persisted state and replay any existing snapshot to `applyCh`.

## Lab 3: Fault-Tolerant Key/Value Service

A linearizable key/value store (`src/kvraft/`) supports `Get`, `Put`, and `Append` operations with deduplication, change of the leader, and snapshot.

### Key/Value Service Without Snapshots (3A)
- **Client (`Clerk` in `src/kvraft/client.go`):** Assigns each request a unique `ID` and the client's `ClientID`, remembers `lastLeader` to reduce round trips, and retries across servers on `ErrWrongLeader` or dropped RPCs (sleeping `100 ms` between full rounds).
- **Server (`KVServer` in `src/kvraft/server.go`):** Raft starts client operations via `rf.Start(op)`, records a wait channel (`WaitFor`) for each client, and blocks until the background `process()` applies the committed entry from `applyCh`.
- **Deduplication:** Tracks the latest applied request ID per client (`LastReqID`) and caches replies so retried `Put`/`Append` requests execute at most once.
- **detection of Leader Change:** Tracks `cmdToOp[index] = Op` to detect an event where a new leader overwrites a log index  and return `CmdOverrideByNewLeaderError`. Runs a `300 ms` term watcher that sends `NewTermError` so waiting clients promptly retry against the new leader.
- **Raft optimizations (`src/raft/raft.go`):** Added `500 ms` RPC timeouts (`waitUntilTimeout`), immediate log replication when idle (`fire` channel), larger batch/log sizes (`BATCH_SIZE = 200`, `MAX_LOGS = 1000`), persisting only when state actually changes, a `become()` helper, and pointer-based RPC calls.

### Key/Value Service With Snapshots (3B)
- **Snapshot persistence & recovery:** Groups durable KV state (`Store`, `LastReqID`, `LastSnapshotIndex`, `LastCmdIndex`) into a `Persistent` struct which is encoded with `labgob`. On startup, restores the state from `persister.ReadSnapshot()`.
- **Automatic compaction:** A background goroutine checks for every `60 ms` and create snapshot by calling `rf.Snapshot(LastCmdIndex, data)` whenever `persister.RaftStateSize() > maxraftstate`.
- **Cache & state cleanup:** Cache & state cleanup: Frees old cached replies using the client's LastReqID, removes finished cmdToOp entries, and skips out-of-order applyCh messages.
- **Thread-safe snapshot** Added locking and duplicate-index checks to rf.Snapshot(), and encoded/decoded Persistent and SnapshotMeta structs directly.

## Lab 4A: Shard Controller

A shard control service (`src/shardctrler/`) that manages numbered configurations which map `NShards` shards to replica groups.

- **Operations:** Supports `Join`, `Leave`, `Move`, and `Query` RPCs. The `Clerk` attaches `(ClientID, ReqID)` to a request, remembers `lastLeader`, and retries across servers (`100 ms` sleep between rounds).
- **Fault tolerance:** Reuses Lab 3's pattern — handlers submit ops via `rf.Start()` and wait on a per-client channel while `process()`/`apply()` execute committed entries in order, deduplicate by checking `LastReq` and replies from cache, and wake up stale waiters when index is overwritten or term changes.
- **Deterministic rebalancing:** `rebalance()` sorts groups by `shard, count, gid` for deterministic order, gives unassigned shards to the least-loaded groups, and shifts shards until counts differ by at most 1.
- **Raft tweak:** Updates `lastApplied` after sending entries to `applyCh` instead of before.