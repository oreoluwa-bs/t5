package raftism

import (
	"encoding/json"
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

type fsmSnapshot struct {
	data map[string]Metadata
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
	f.mu.RLock()
	defer f.mu.RUnlock()

	clone := make(map[string]Metadata, len(f.objects))
	for k, v := range f.objects {
		clone[k] = v
	}

	return &fsmSnapshot{data: clone}, nil
}

func (f *ObjectFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}

	var restored map[string]Metadata
	if err := json.Unmarshal(data, &restored); err != nil {
		return err
	}

	f.mu.Lock()
	f.objects = restored
	f.mu.Unlock()
	return nil

}

func (f *ObjectFSM) GetMetadata(objectKey string) (Metadata, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	m, ok := f.objects[objectKey]
	return m, ok
}

// ReferencedIDs returns the set of object IDs referenced by metadata.
// Used by garbage collection to find unreferenced files.
func (f *ObjectFSM) ReferencedIDs() map[string]struct{} {
	f.mu.RLock()
	defer f.mu.RUnlock()

	ids := make(map[string]struct{}, len(f.objects))
	for _, m := range f.objects {
		ids[m.ObjectID] = struct{}{}
	}
	return ids
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		// Serialize data (JSON, Protocol Buffers, or Gob)
		byteData, err := json.Marshal(s.data)
		if err != nil {
			return err
		}

		// Write to the snapshot sink
		if _, err := sink.Write(byteData); err != nil {
			return err
		}

		return sink.Close()
	}()

	if err != nil {
		sink.Cancel() // Safely abort if the write fails
	}
	return err
}

func (s *fsmSnapshot) Release() {
	// No-op or cleanup logic if memory needs to be manually cleared
}
