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

	finalPath, m, err := GetFromDisk(UPLOAD_DIR, key)
	if err != nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, m.SHA256))
	if m.ContentType != "" {
		w.Header().Set("Content-Type", m.ContentType)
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

	hash, err := SaveToDisk(UPLOAD_DIR, key, body, r.Header.Get("Content-Type"))
	if err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("ETag", fmt.Sprintf(`"%s"`, hash))
	w.WriteHeader(http.StatusCreated)
	w.Write([]byte("Object: " + key))
}

func (o *Object) deleteObject(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	o.l.Info("object delete", "key", key)

	if err := DeleteFromDisk(UPLOAD_DIR, key); os.IsNotExist(err) {
		http.Error(w, "Not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func GetFromDisk(basePath, key string) (path string, hash objectMeta, err error) {
	finalPath := filepath.Join(UPLOAD_DIR, key)

	if _, err := os.Stat(finalPath); err != nil {
		return "", objectMeta{}, err
	}

	m, err := readMeta(finalPath)
	if err == nil {
		return "", objectMeta{}, err
	}

	return finalPath, m, err
}

func SaveToDisk(basePath, key string, body []byte, contentType string) (string, error) {

	if err := os.MkdirAll(basePath, 0755); err != nil {
		return "", err
	}
	dstPath := filepath.Join(basePath, key)

	h := sha256.Sum256(body)
	hash := hex.EncodeToString(h[:])

	if err := os.WriteFile(dstPath, body, 0644); err != nil {
		return "", err
	}

	writeMeta(dstPath, objectMeta{
		SHA256:      hash,
		ContentType: contentType,
	})

	return hash, nil
}

func DeleteFromDisk(basePath, key string) error {
	dstPath := filepath.Join(basePath, key)

	if err := os.Remove(dstPath); err != nil {
		return err
	}

	deleteMeta(dstPath)

	return nil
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
