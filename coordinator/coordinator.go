package coordinator

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/oreoluwa-bs/t5/handlers"
)

type Coordinator struct {
	addr   string
	peers  []string
	client *http.Client
}

func NewCordinator(addr string, peers []string) *Coordinator {
	client := &http.Client{
		Timeout: 10 * time.Second,
	}

	return &Coordinator{
		client: client,
		peers:  peers,
		addr:   addr,
	}
}

func (c *Coordinator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	basePath := "./uploads/" + c.addr[1:]

	key := r.PathValue("key")

	if r.Method == http.MethodGet {
		finalPath, m, err := handlers.GetFromDisk(basePath, key)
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

		if r.Header.Get("X-Forwarded") == "true" {
			handlers.SaveToDisk(basePath, key, body, r.Header.Get("Content-Type"))
			w.WriteHeader(http.StatusCreated)
			return
		}
		if _, err := handlers.SaveToDisk(basePath, key, body, r.Header.Get("Content-Type")); err != nil {
			http.Error(w, "failed to save", http.StatusInternalServerError)
			return
		}

		var wg sync.WaitGroup
		var mu sync.Mutex
		success := 1

		for _, peer := range c.peers {
			if peer == c.addr {
				continue
			}

			wg.Add(1)

			go func(peer string) {
				defer wg.Done()
				url := fmt.Sprintf("http://localhost%s/object/%s", peer, key)

				req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(body))
				if err != nil {
					return
				}
				req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
				req.Header.Set("X-Forwarded", "true")

				resp, err := c.client.Do(req)
				if err != nil {
					return
				}

				defer resp.Body.Close()

				if resp.StatusCode == http.StatusCreated {
					mu.Lock()
					success++
					mu.Unlock()
				}

			}(peer)
		}

		wg.Wait()

		if success > len(c.peers)/2 {
			w.WriteHeader(http.StatusCreated)
			w.Write([]byte("Object: " + key))
		} else {
			http.Error(w, "write quorum not reached", http.StatusServiceUnavailable)
		}
		return
	}

	if r.Method == http.MethodDelete {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Bad request", http.StatusBadRequest)
			return
		}
		defer r.Body.Close()

		if r.Header.Get("X-Forwarded") == "true" {
			handlers.DeleteFromDisk(basePath, key)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if err := handlers.DeleteFromDisk(basePath, key); err != nil {
			http.Error(w, "failed to delete", http.StatusInternalServerError)
			return
		}

		var wg sync.WaitGroup
		var mu sync.Mutex
		success := 1

		for _, peer := range c.peers {
			if peer == c.addr {
				continue
			}
			wg.Add(1)

			go func(peer string) {
				defer wg.Done()
				url := fmt.Sprintf("http://localhost%s/object/%s", peer, key)

				req, err := http.NewRequest(http.MethodDelete, url, bytes.NewReader(body))
				if err != nil {
					return
				}
				req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
				req.Header.Set("X-Forwarded", "true")

				resp, err := c.client.Do(req)
				if err != nil {
					return
				}

				defer resp.Body.Close()

				if resp.StatusCode == http.StatusNoContent {
					mu.Lock()
					success++
					mu.Unlock()
				}

			}(peer)
		}

		wg.Wait()

		if success > len(c.peers)/2 {
			w.WriteHeader(http.StatusNoContent)
			w.Write([]byte("Object: " + key))
		} else {
			http.Error(w, "write quorum not reached", http.StatusServiceUnavailable)
		}
		return
	}

	http.Error(w, "Unsupported Method", http.StatusMethodNotAllowed)
}
