Distributed Key Value Store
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