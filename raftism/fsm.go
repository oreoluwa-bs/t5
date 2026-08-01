package raftism

import (
	"io"
	llog "log"
	"sync"

	"github.com/hashicorp/raft"
)

type Metadata struct {
	ObjectID         string
	Size             int64
	Checksum         string
	ContentType      string
	ReplicaLocations []string
}

type ObjectFSM struct {
	mu      sync.RWMutex
	objects map[string]Metadata
}

func New() *ObjectFSM {
	return &ObjectFSM{
		objects: make(map[string]Metadata),
	}
}

// Apply is called on every node when a log entry commits.
// It receives the raw bytes from the log and run the command.
func (f *ObjectFSM) Apply(log *raft.Log) interface{} {
	cmd, err := decode(log.Data)
	if err != nil {
		llog.Panic(err)
		return nil
	}

	switch cmd.Op {
	case "put":
		f.mu.Lock()
		f.objects[cmd.ObjectKey] = Metadata{
			ObjectID:         cmd.ObjectID,
			Size:             cmd.Size,
			Checksum:         cmd.Checksum,
			ContentType:      cmd.ContentType,
			ReplicaLocations: cmd.ReplicaLocations,
		}
		f.mu.Unlock()
	case "delete":
		f.mu.Lock()
		delete(f.objects, cmd.ObjectKey)
		f.mu.Unlock()
	}

	return nil
}

func (f *ObjectFSM) Snapshot() (raft.FSMSnapshot, error) {
	return &raft.MockSnapshot{}, nil
}

func (f *ObjectFSM) Restore(rc io.ReadCloser) error {
	return nil
}

func (f *ObjectFSM) GetMetadata(objectKey string) (Metadata, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	m, ok := f.objects[objectKey]
	return m, ok
}
