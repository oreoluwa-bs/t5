package coordinator

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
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
	return &Coordinator{
		client: &http.Client{Timeout: 10 * time.Second},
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

		if r.Header.Get("X-Proxy-Forward") == "true" {
			http.Error(w, "write proxy loop detected", http.StatusServiceUnavailable)
			return
		}

		cmd := raftism.Command{
			Op:          "put",
			Key:         key,
			Body:        body,
			ContentType: r.Header.Get("Content-Type"),
		}

		future := c.rft.Apply(raftism.Encode(cmd), 10*time.Second)
		if err := future.Error(); err != nil {
			if leader := c.rft.Leader(); leader != "" {
				c.proxyToLeader(w, r.Method, string(leader), key, body, r.Header.Get("Content-Type"))
				return
			}
			http.Error(w, "consensus failed", http.StatusServiceUnavailable)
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

		if r.Header.Get("X-Proxy-Forward") == "true" {
			http.Error(w, "delete proxy loop detected", http.StatusServiceUnavailable)
			return
		}

		cmd := raftism.Command{
			Op:          "delete",
			Key:         key,
			Body:        body,
			ContentType: r.Header.Get("Content-Type"),
		}

		future := c.rft.Apply(raftism.Encode(cmd), 10*time.Second)
		if err := future.Error(); err != nil {
			if leader := c.rft.Leader(); leader != "" {
				c.proxyToLeader(w, r.Method, string(leader), key, body, r.Header.Get("Content-Type"))
				return
			}
			http.Error(w, "consensus failed", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusNoContent)
		return
	}

	http.Error(w, "Unsupported Method", http.StatusMethodNotAllowed)
}

func (c *Coordinator) proxyToLeader(w http.ResponseWriter, method, leaderRaft, key string, body []byte, contentType string) {
	leaderHTTP := raftToHTTPAddr(leaderRaft)
	if leaderHTTP == "" {
		http.Error(w, "failed to resolve leader address", http.StatusInternalServerError)
		return
	}

	url := fmt.Sprintf("%s/object/%s", leaderHTTP, key)
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "proxy request failed", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Proxy-Forward", "true")

	resp, err := c.client.Do(req)
	if err != nil {
		http.Error(w, "failed to reach leader", http.StatusServiceUnavailable)
		return
	}
	defer resp.Body.Close()

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func raftToHTTPAddr(raftAddr string) string {
	parts := strings.Split(raftAddr, ":")
	if len(parts) != 2 {
		return ""
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil {
		return ""
	}
	return fmt.Sprintf("http://%s:%d", parts[0], port-1000)
}
