# ShardKV

ShardKV is a small distributed key-value database in Go. It keeps a history of each key and makes writes to multiple shards visible at a single revision. Each shard has its own Raft log, leader and snapshots. A separate Raft group records transaction decisions.

The interesting case is a crash between committing the first shard and committing the last. The first shard may have the new value on disk, but readers still see the last **published** revision. The next leader resumes the decision and publishes the new revision only after all participants finish.

## Run a three-node cluster

Install Go 1.23 or newer, Make and Bash. The process test also needs Python 3.10+ with its standard library. No external database or service is required.

```sh
make check
./scripts/cluster.sh
```

The demo uses loopback ports 7100–7103, 7110–7113 and 7120–7123. Press Ctrl-C to stop. Restarting reuses `data/demo`. For one process, run `go run ./cmd/shardkv -data data/single` instead.

In another terminal, inspect the elections. The first entry in `leaders` is the coordinator, followed by the two data shards. Once all three have elected leaders, send requests to any HTTP port.

```sh
url=http://127.0.0.1:7100
curl -sS "$url/v1/status"
curl -sS "$url/v1/txn" -H 'Content-Type: application/json' \
    -d '{"id":"open","writes":[{"key":"a","value":"100"},{"key":"b","value":"50"}]}'
curl -sS "$url/v1/txn" -H 'Content-Type: application/json' \
    -d '{"id":"transfer","writes":[{"key":"a","value":"90","if_revision":1},{"key":"b","value":"60","if_revision":1}]}'
curl -sS "$url/v1/read?key=a&key=b"
curl -sS "$url/v1/read?key=a&key=b&at=1"
```

On a fresh cluster `a` and `b` hash to different shards. The latest read returns 90 and 60. Revision 1 still returns 100 and 50. Submitting `transfer` again returns the original receipt. This example uses client-computed values, so the revision checks prevent overwriting a concurrent change.

## Contract

| Endpoint | Behavior |
| --- | --- |
| `POST /v1/txn` | Submit a unique `id` and 1–128 distinct writes. Each has a `key` and either a string `value` or `"delete":true`. The maximum request body is 128 KiB. |
| `GET /v1/read?key=a&key=b[&at=R]` | Fetch up to 128 keys at a common published revision. A missing or deleted key has `value: null` and revision 0. An empty string is a stored value. A future revision returns 400. |
| `GET /v1/status` | Inspect this node's local journal progress and its view of the leader IDs. This is diagnostic and can lag. |

An optional `if_revision` compares the latest version of that key before the transaction. Zero means absent. Any mismatch aborts the entire transaction with HTTP 409 and the conflicting key. Aborts consume a sequence number, so revision gaps are normal. Reusing an ID with a different ordered list of writes returns 409. After a timeout or 503, retry with the same ID and writes. A failed response can still correspond to a committed transaction.

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant J as Journal Raft group
    participant A as Shard A Raft group
    participant B as Shard B Raft group
    C->>J: Begin with ID and writes
    J->>A: Prepare A
    J->>B: Prepare B
    A-->>J: Replicated vote
    B-->>J: Replicated vote
    J->>J: Commit or abort decision
    J->>A: Resolve
    J->>B: Resolve
    A-->>J: Applied
    B-->>J: Applied
    J->>J: Publish snapshot and receipt
    J-->>C: Result
```

Arrows between groups show logical dependencies. Every node hosts one replica of every group. Leaders learn votes and decisions by reading the committed state of their local replicas. The only inter-node protocols are Raft over TCP and forwarding HTTP requests to the journal leader.

1. **Order.** The journal serializes transactions, assigns a monotonically increasing sequence and partitions the writes by FNV-1a hash. One transaction may be in progress at a time.
2. **Prepare.** Each touched shard checks preconditions and replicates a staged write set and a vote. Staging changes no visible records.
3. **Decide.** The journal leader records a commit only after every participant votes yes. A conflict produces an abort. Loss of a quorum blocks progress. A timeout never overrides a decision.
4. **Resolve and publish.** Shards append a version or discard the staged writes. Once every affected shard has finalized, the journal stores the receipt and, for commits, advances the visible revision. Sequence fences make repeated protocol messages harmless.
5. **Read.** The journal leader executes a Raft barrier, chooses one timestamp and checks per-shard application fences. A lagging replica returns 503. A binary search selects each key's newest version at or before the timestamp.

[HashiCorp Raft](https://github.com/hashicorp/raft) provides elections and replication. BoltDB stores each group's log and stable state. File snapshots preserve the state machines, including pending transactions, votes, complete MVCC history and receipts. The transaction protocol lives in [protocol.go](internal/store/protocol.go) and the deterministic state transitions in [state.go](internal/store/state.go).

## Failure tests

`make test` runs the Go race detector. One test pauses the coordinator after a durable decision, applies only the first participant, checks the old snapshot, snapshots all groups, restarts and verifies the completed transaction. Other tests exercise stale messages, concurrent retries, compare-and-set failures, tombstones and restore validation.

`make integration` launches three independent binaries with separate temporary disks and real TCP connections. It checks concurrent reads during writes, rejects a cross-shard conflict, kills each elected group leader in turn, verifies progress on two surviving nodes, checks that a minority cannot acknowledge a new write or a latest read, then restarts the entire cluster. Run it without other services on the test ports. The script chooses available loopback ports and cleans up its own children.

## Deployment boundaries

Use this project on a trusted private network. The HTTP and Raft listeners have no authentication or TLS. Configure identical static `-peers a=IP:PORT,b=IP:PORT,c=IP:PORT` and `-shards N` flags, unique `-node` IDs and private `-data` directories. Each node uses its base port for HTTP, base + 1 for the journal and base + 2 through base + N + 1 for shards. Never share a data directory. The configuration is checked on restart.

This design favors a small, inspectable recovery protocol. All nodes hold all shards, the journal serializes writes, and history and receipts grow without bound. There is no online rebalancing, independent shard placement, version garbage collection or multi-statement SQL interface. Replication tolerates a minority of failed voters per group. It cannot repair loss of a majority's persistent state.
