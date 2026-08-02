# t5 — A Distributed Object Store in Go

A 3-node, S3-style object store built from scratch as a distributed-systems learning project. ~990 lines of Go, one runtime dependency (`hashicorp/raft`).

## What it does

- `PUT /object/{key}` — upload (raw body, checksummed, replicated with quorum)
- `GET /object/{key}` — download (strong read-after-write: reads go through the leader; read repair if a node missed a write)
- `DELETE /object/{key}` — delete (metadata first, then bytes, then GC)

## Architecture

```
client → Coordinator (any node) → Raft metadata plane (key → object record)
                                → DiskStore data plane (objects/<sha256>)
                                → parallel byte replication to peers
```

- **Metadata plane**: Raft-replicated map of key → {object ID, size, checksum, content type, replica locations}
- **Data plane**: content-addressed bytes on disk, staged temp-file writes with atomic rename
- **Durability**: BoltDB Raft stores, file snapshots, FSM Snapshot/Restore
- **Ops**: read repair, 30s garbage collection, path-traversal guard

## Run it

```bash
# Three terminals
go run ./cmd -addr=:8001 -raft-port=:9001 -raft-peers=:9002,:9003 -peers=:8002,:8003
go run ./cmd -addr=:8002 -raft-port=:9002 -raft-peers=:9001,:9003 -peers=:8001,:8003
go run ./cmd -addr=:8003 -raft-port=:9003 -raft-peers=:9001,:9002 -peers=:8001,:8002

# Use it — talk to any node, writes auto-proxy to the leader
curl -X PUT -d "hello" http://localhost:8002/object/greeting
curl http://localhost:8001/object/greeting
curl -X DELETE http://localhost:8001/object/greeting
```

Data lives in `uploads/<port>/objects/`, Raft state in `uploads/<port>/raft/`.

## Layout

```
cmd/            entry point, flags, Raft bootstrap, GC ticker
coordinator/    public API, leader proxying, replication, read repair, GC
raftism/        metadata FSM (Apply, Snapshot, Restore) + commands
object/         DiskStore: content-addressed byte storage
```

## The story

- `SHORT_ARTICLE.md` — 5 lessons, read in 5 minutes
- `ARTICLE_DRAFT.md` — the full journey, every bug included
