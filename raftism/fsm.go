package raftism

import (
	"io"

	"github.com/hashicorp/raft"
	"github.com/oreoluwa-bs/t5/object"
)

type ObjectFSM struct {
	basePath string
}

func New(basePath string) *ObjectFSM {
	return &ObjectFSM{
		basePath: basePath,
	}
}

// Apply is called on every node when a log entry commits.
// It receives the raw bytes from the log and run the command.
func (f *ObjectFSM) Apply(log *raft.Log) interface{} {
	cmd := decode(log.Data)

	switch cmd.Op {
	case "put":
		object.SaveToDisk(f.basePath, cmd.Key, cmd.Body, cmd.ContentType)
	case "delete":
		object.DeleteFromDisk(f.basePath, cmd.Key)
	}

	return nil
}

func (f *ObjectFSM) Snapshot() (raft.FSMSnapshot, error) {
	return &raft.MockSnapshot{}, nil
}

func (f *ObjectFSM) Restore(rc io.ReadCloser) error {
	return nil
}
