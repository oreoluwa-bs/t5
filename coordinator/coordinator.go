package coordinator

import (
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/hashicorp/raft"
	"github.com/oreoluwa-bs/t5/object"
	"github.com/oreoluwa-bs/t5/raftism"
)

type Coordinator struct {
	addr   string
	client *http.Client
	fsm    *raftism.ObjectFSM
	rft    *raft.Raft
}

func NewCordinator(addr string, fsm *raftism.ObjectFSM, rft *raft.Raft) *Coordinator {
	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	return &Coordinator{
		client: client,
		fsm:    fsm,
		addr:   addr,
		rft:    rft,
	}
}

func (c *Coordinator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	basePath := "./uploads/" + c.addr[1:]

	key := r.PathValue("key")

	if r.Method == http.MethodGet {
		finalPath, m, err := object.GetFromDisk(basePath, key)
		if err != nil {
			http.Error(w, "File not found", http.StatusNotFound)
			return
		}

		w.Header().Set("ETag", fmt.Sprintf(`"%s"`, m.SHA256))
		if m.ContentType != "" {
			w.Header().Set("Content-Type", m.ContentType)
		}

		http.ServeFile(w, r, finalPath)
		return
	}

	if r.Method == http.MethodPut {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Bad request", http.StatusBadRequest)
			return
		}
		defer r.Body.Close()

		cmd := raftism.Command{
			Op:          "put",
			Key:         key,
			Body:        body,
			ContentType: r.Header.Get("Content-Type"),
		}

		future := c.rft.Apply(raftism.Encode(cmd), 10*time.Second)
		if err := future.Error(); err != nil {
			http.Error(w, "consesus failed", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("Object: " + key))
		return
	}

	if r.Method == http.MethodDelete {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Bad request", http.StatusBadRequest)
			return
		}
		defer r.Body.Close()

		cmd := raftism.Command{
			Op:          "delete",
			Key:         key,
			Body:        body,
			ContentType: r.Header.Get("Content-Type"),
		}

		future := c.rft.Apply(raftism.Encode(cmd), 10*time.Second)
		if err := future.Error(); err != nil {
			http.Error(w, "consesus failed", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusNoContent)
		w.Write([]byte("Object: " + key))

		return
	}

	http.Error(w, "Unsupported Method", http.StatusMethodNotAllowed)
}
