package handlers

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
)

type Object struct {
	l *slog.Logger
}

func NewObject(l *slog.Logger) *Object {

	return &Object{
		l,
	}
}

const MAX_UPLOAD_SIZE = 10 * 1024 * 1024 // 10mb
const UPLOAD_DIR = "./uploads"

func (o *Object) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		o.getObject(w, r)
		return
	}

	if r.Method == http.MethodPut {
		o.putObject(w, r)
		return
	}

	if r.Method == http.MethodDelete {
		o.deleteObject(w, r)
		return
	}

	http.Error(w, "Unsupported Method", http.StatusMethodNotAllowed)
}

func (o *Object) getObject(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	o.l.Info("object requested", "key", key)

	finalPath := filepath.Join(UPLOAD_DIR, key)

	if _, err := os.Stat(finalPath); os.IsNotExist(err) {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	if m, err := readMeta(finalPath); err == nil {
		w.Header().Set("ETag", fmt.Sprintf(`"%s"`, m.SHA256))
		if m.ContentType != "" {
			w.Header().Set("Content-Type", m.ContentType)
		}
	}

	http.ServeFile(w, r, finalPath)
}

func (o *Object) putObject(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	o.l.Info("object put", "key", key)

	r.Body = http.MaxBytesReader(w, r.Body, MAX_UPLOAD_SIZE)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "File too large (Max 10MB)", http.StatusBadRequest)
		return
	}
	r.Body.Close()

	if err := os.MkdirAll(UPLOAD_DIR, 0755); err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}
	dstPath := filepath.Join(UPLOAD_DIR, key)

	h := sha256.Sum256(body)
	etag := hex.EncodeToString(h[:])

	if err := os.WriteFile(dstPath, body, 0644); err != nil {
		http.Error(w, "Failed to save file", http.StatusInternalServerError)
		return
	}

	writeMeta(dstPath, objectMeta{
		SHA256:      etag,
		ContentType: r.Header.Get("Content-Type"),
	})

	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, etag))
	w.WriteHeader(http.StatusCreated)
	w.Write([]byte("Object: " + key))
}

func (o *Object) deleteObject(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	o.l.Info("object delete", "key", key)

	dstPath := filepath.Join(UPLOAD_DIR, key)

	if err := os.Remove(dstPath); os.IsNotExist(err) {
		http.Error(w, "Not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	deleteMeta(dstPath)

	w.WriteHeader(http.StatusNoContent)
}

type objectMeta struct {
	SHA256      string `json:"sha256"`
	ContentType string `json:"content_type"`
}

func writeMeta(objPath string, m objectMeta) {
	data, _ := json.Marshal(m)
	os.WriteFile(objPath+".meta", data, 0644)
}

func readMeta(objPath string) (objectMeta, error) {
	data, err := os.ReadFile(objPath + ".meta")
	if err != nil {
		return objectMeta{}, err
	}
	var m objectMeta
	err = json.Unmarshal(data, &m)
	return m, err
}

func deleteMeta(objPath string) {
	os.Remove(objPath + ".meta")
}
