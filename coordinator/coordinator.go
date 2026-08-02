package coordinator

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	"github.com/oreoluwa-bs/t5/object"
	"github.com/oreoluwa-bs/t5/raftism"
)

type Coordinator struct {
	addr     string
	client   *http.Client
	fsm      *raftism.ObjectFSM
	rft      *raft.Raft
	store    object.Store
	peerHttp []string
}

func NewCordinator(addr string, fsm *raftism.ObjectFSM, rft *raft.Raft, store object.Store, peerHTTP []string) *Coordinator {
	return &Coordinator{
		client:   &http.Client{Timeout: 10 * time.Second},
		fsm:      fsm,
		addr:     addr,
		rft:      rft,
		store:    store,
		peerHttp: peerHTTP,
	}
}

func (c *Coordinator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	leader, _ := c.rft.LeaderWithID()
	isLeader := c.rft.State() == raft.Leader

	if r.Method == http.MethodGet {
		if !isLeader {
			if r.Header.Get("X-Proxy-Forward") == "true" {
				http.Error(w, "read proxy loop detected", http.StatusServiceUnavailable)
				return
			}
			if leader == "" {
				http.Error(w, "leader unavailable", http.StatusServiceUnavailable)
				return
			}

			c.proxyToLeader(w, r.Method, string(leader), key, nil, "")
			return
		}

		// The leader can be momentarily behind its own commit index.
		// Barrier appends a no-op entry and waits until it is applied,
		// guaranteeing every prior committed write is visible.
		if err := c.rft.Barrier(10 * time.Second).Error(); err != nil {
			http.Error(w, "consensus failed", http.StatusServiceUnavailable)
			return
		}

		m, ok := c.fsm.GetMetadata(key)
		if !ok {
			http.Error(w, "File not found", http.StatusNotFound)
			return
		}

		w.Header().Set("ETag", fmt.Sprintf(`"%s"`, m.Checksum))
		if m.ContentType != "" {
			w.Header().Set("Content-Type", m.ContentType)
		}

		f, err := c.store.Open(m.ObjectID)
		if err == nil {
			defer f.Close()

			w.Header().Set("Content-Length", strconv.FormatInt(m.Size, 10))
			if _, err := io.Copy(w, f); err != nil {
				return
			}

			return
		}

		// http.ServeFile(w, r,)
		// http.ServeFile(w, r, m.ObjectID)

		for _, loc := range m.ReplicaLocations {
			if loc == c.addr {
				continue
			}

			req, err := http.NewRequest(http.MethodGet, loc+"/internal/object/"+m.ObjectID, nil)
			if err != nil {
				continue
			}
			req.Header.Set("X-Storage-Internal", "true")

			resp, err := c.client.Do(req)
			if err != nil || resp.StatusCode != 200 {
				continue
			}

			rec, err := c.store.Put(resp.Body)
			if err == nil && rec.ObjectID == m.ObjectID {
				f, _ := c.store.Open(m.ObjectID)
				defer f.Close()

				w.Header().Set("Content-Length", strconv.FormatInt(m.Size, 10))
				if _, err := io.Copy(w, f); err != nil {
					return
				}
				return
			}

		}

		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	if r.Method == http.MethodPut {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Bad request", http.StatusBadRequest)
			return
		}
		defer r.Body.Close()

		if !isLeader {
			if r.Header.Get("X-Proxy-Forward") == "true" {
				http.Error(w, "write proxy loop detected", http.StatusServiceUnavailable)
				return
			}
			if leader == "" {
				http.Error(w, "leader unavailable", http.StatusServiceUnavailable)
				return
			}

			c.proxyToLeader(w, r.Method, string(leader), key, body, r.Header.Get("Content-Type"))
			return
		}

		rec, err := c.store.Put(bytes.NewReader(body))
		if err != nil {
			http.Error(w, "could not upload object", http.StatusInternalServerError)
			return
		}

		totalNodes := 1 + len(c.peerHttp)
		quorum := (totalNodes / 2) + 1
		locations, successful := c.replicate(http.MethodPut, rec.ObjectID, body, http.StatusCreated)
		if successful < quorum {
			c.store.Delete(rec.ObjectID)
			http.Error(w, "could not upload object", http.StatusServiceUnavailable)
			return
		}

		cmd := raftism.Command{
			Op:               "put",
			ObjectID:         rec.ObjectID,
			ObjectKey:        key,
			ContentType:      r.Header.Get("Content-Type"),
			Checksum:         rec.Checksum,
			Size:             rec.Size,
			ReplicaLocations: locations,
		}

		dcmd, err := raftism.Encode(cmd)
		if err != nil {
			c.store.Delete(rec.ObjectID)
			http.Error(w, "encoding failed", http.StatusInternalServerError)
			return
		}

		future := c.rft.Apply(dcmd, 10*time.Second)
		if err := future.Error(); err != nil {
			c.store.Delete(rec.ObjectID)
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

		if !isLeader {
			if r.Header.Get("X-Proxy-Forward") == "true" {
				http.Error(w, "delete proxy loop detected", http.StatusServiceUnavailable)
				return
			}
			if leader == "" {
				http.Error(w, "leader unavailable", http.StatusServiceUnavailable)
				return
			}

			c.proxyToLeader(w, r.Method, string(leader), key, body, r.Header.Get("Content-Type"))
			return
		}

		m, ok := c.fsm.GetMetadata(key)
		if !ok {
			http.Error(w, "File not found", http.StatusNotFound)
			return
		}

		cmd := raftism.Command{
			Op:          "delete",
			ObjectID:    m.ObjectID,
			ObjectKey:   key,
			ContentType: m.ContentType,
			Checksum:    m.Checksum,
			Size:        m.Size,
		}

		dcmd, err := raftism.Encode(cmd)
		if err != nil {
			http.Error(w, "encoding failed", http.StatusInternalServerError)
			return
		}

		future := c.rft.Apply(dcmd, 10*time.Second)
		if err := future.Error(); err != nil {
			http.Error(w, "consensus failed", http.StatusServiceUnavailable)
			return
		}

		if err := c.store.Delete(m.ObjectID); err != nil {
			http.Error(w, "could not delete object", http.StatusInternalServerError)
			return
		}

		totalNodes := 1 + len(c.peerHttp)
		quorum := (totalNodes / 2) + 1
		_, successful := c.replicate(http.MethodDelete, m.ObjectID, body, http.StatusNoContent)
		if successful < quorum {
			http.Error(w, "could not upload object", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusNoContent)
		return
	}

	http.Error(w, "Unsupported Method", http.StatusMethodNotAllowed)
}

func (c *Coordinator) replicate(method, objectID string, body []byte, expectedStatusCode int) ([]string, int) {
	type result struct {
		peer    string
		success bool
	}

	results := make(chan result, len(c.peerHttp))

	for _, peer := range c.peerHttp {
		go func(peer string) {
			req, err := http.NewRequest(method, peer+"/internal/object/"+objectID, bytes.NewReader(body))
			if err != nil {
				results <- result{peer, false}
				return
			}
			req.Header.Set("X-Storage-Internal", "true")

			resp, err := c.client.Do(req)
			if err != nil {
				results <- result{peer, false}
				return
			}

			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()

			results <- result{peer, resp.StatusCode == expectedStatusCode}
		}(peer)
	}

	successful := 1
	locations := []string{
		c.addr,
	}

	for range c.peerHttp { // read exactly one result per peer
		r := <-results
		if r.success {
			successful++
			locations = append(locations, r.peer)
		}
	}

	return locations, successful
}

func (c *Coordinator) proxyToLeader(w http.ResponseWriter, method, leaderRaft, key string, body []byte, contentType string) {
	leaderHTTP := raftToHTTPAddr(leaderRaft)
	if leaderHTTP == "" {
		http.Error(w, "failed to resolve leader address", http.StatusInternalServerError)
		return
	}

	url := fmt.Sprintf("%s/object/%s", leaderHTTP, url.PathEscape(key))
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

func (c *Coordinator) Internal() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Method == http.MethodGet {
			c.internalGet(w, r)
			return
		}

		if r.Method == http.MethodPut {
			c.internalPut(w, r)
			return
		}

		if r.Method == http.MethodDelete {
			c.InternalDelete(w, r)
			return
		}

		http.Error(w, "Unsupported Method", http.StatusMethodNotAllowed)
	})
}

func (c *Coordinator) internalGet(w http.ResponseWriter, r *http.Request) {
	objectID := r.PathValue("objectID")

	if !object.IsValidObjectID(objectID) {
		http.Error(w, "invalid object id", http.StatusBadRequest)
		return
	}

	isStorage := r.Header.Get("X-Storage-Internal") == "true"
	if !isStorage {
		http.Error(w, "not authorized", http.StatusUnauthorized)
		return
	}

	f, err := c.store.Open(objectID)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	defer f.Close()
	io.Copy(w, f)
	return

}

func (c *Coordinator) internalPut(w http.ResponseWriter, r *http.Request) {
	objectID := r.PathValue("objectID")

	if !object.IsValidObjectID(objectID) {
		http.Error(w, "invalid object id", http.StatusBadRequest)
		return
	}

	isStorage := r.Header.Get("X-Storage-Internal") == "true"
	if !isStorage {
		http.Error(w, "not authorized", http.StatusUnauthorized)
		return
	}

	rec, err := c.store.Put(r.Body)
	defer r.Body.Close()
	if err != nil {
		http.Error(w, "could not upload object", http.StatusInternalServerError)
		return
	}

	if rec.Checksum != objectID {
		c.store.Delete(rec.ObjectID)
		http.Error(w, "could not upload object: checksum mismatch", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
	w.Write([]byte("Object: " + objectID))
	return

}

func (c *Coordinator) InternalDelete(w http.ResponseWriter, r *http.Request) {
	objectID := r.PathValue("objectID")

	if !object.IsValidObjectID(objectID) {
		http.Error(w, "invalid object id", http.StatusBadRequest)
		return
	}

	isStorage := r.Header.Get("X-Storage-Internal") == "true"
	if !isStorage {
		http.Error(w, "not authorized", http.StatusUnauthorized)
		return
	}

	err := c.store.Delete(objectID)
	defer r.Body.Close()
	if err != nil {
		http.Error(w, "could not delete object", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
	w.Write([]byte("Object: " + objectID))
	return
}

// GC deletes locally stored object bytes that no metadata references.
// Call only when this node's FSM is caught up with the Raft log,
// otherwise live objects may be swept.
func (c *Coordinator) GC() error {
	referenced := c.fsm.ReferencedIDs()

	ids, err := c.store.List()
	if err != nil {
		return err
	}

	for _, id := range ids {
		if _, ok := referenced[id]; ok {
			continue
		}
		if err := c.store.Delete(id); err != nil {
			return err
		}
	}

	return nil
}
