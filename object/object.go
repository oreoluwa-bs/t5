package object

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

var ErrInvalidObjectID = errors.New("invalid object id")

type Receipt struct {
	ObjectID string
	Size     int64
	Checksum string
}

type Store interface {
	Put(reader io.Reader) (Receipt, error)
	Open(objectID string) (io.ReadCloser, error)
	Delete(objectID string) error
	Exists(objectID string) bool
	List() ([]string, error)
}

type DiskStore struct {
	basePath string
}

func NewDiskStore(basePath string) *DiskStore {
	return &DiskStore{basePath: basePath}
}

// IsValidObjectID reports whether id is a safe object identifier.
// Object IDs are SHA-256 hex digests: exactly 64 lowercase hex chars.
// Anything else must never reach the filesystem.
func IsValidObjectID(id string) bool {
	if len(id) != sha256.Size*2 {
		return false
	}
	for _, c := range id {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return false
		}
	}
	return true
}

func (d *DiskStore) Open(objectID string) (io.ReadCloser, error) {
	if !IsValidObjectID(objectID) {
		return nil, ErrInvalidObjectID
	}

	finalPath := d.objectPath(objectID)

	file, err := os.Open(finalPath)
	if err != nil {
		return nil, err
	}

	return file, nil
}

func (d *DiskStore) Put(reader io.Reader) (Receipt, error) {

	objectsDir := filepath.Join(d.basePath, "objects")

	if err := os.MkdirAll(objectsDir, 0755); err != nil {
		return Receipt{}, err
	}

	tempFile, err := os.CreateTemp(objectsDir, "object-*")
	if err != nil {
		return Receipt{}, err
	}

	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	hash := sha256.New()
	writer := io.MultiWriter(tempFile, hash)

	size, err := io.Copy(writer, reader)
	if err != nil {
		tempFile.Close()
		return Receipt{}, err
	}

	if err := tempFile.Sync(); err != nil {
		tempFile.Close()
		return Receipt{}, err
	}

	if err := tempFile.Close(); err != nil {
		return Receipt{}, err
	}

	checksum := hex.EncodeToString(hash.Sum(nil))
	finalPath := filepath.Join(objectsDir, checksum)

	if err := os.Rename(tempPath, finalPath); err != nil {
		return Receipt{}, err
	}

	receipt := Receipt{
		ObjectID: checksum,
		Checksum: checksum,
		Size:     size,
	}

	return receipt, nil
}

func (d *DiskStore) Delete(objectID string) error {
	if !IsValidObjectID(objectID) {
		return ErrInvalidObjectID
	}

	finalPath := d.objectPath(objectID)

	if _, err := os.Stat(finalPath); err != nil {
		return err
	}

	return os.Remove(finalPath)
}

func (d *DiskStore) Exists(objectID string) bool {
	if !IsValidObjectID(objectID) {
		return false
	}

	finalPath := d.objectPath(objectID)
	if _, err := os.Stat(finalPath); err != nil {
		return false
	}

	return true
}

// List returns the object IDs stored on disk. Used by garbage collection.
func (d *DiskStore) List() ([]string, error) {
	objectsDir := filepath.Join(d.basePath, "objects")

	entries, err := os.ReadDir(objectsDir)
	if err != nil {
		return nil, err
	}

	var ids []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ids = append(ids, e.Name())
	}
	return ids, nil
}

func (d *DiskStore) objectPath(objectID string) string {
	return filepath.Join(d.basePath, "objects", objectID)
}

func GetObjectHash(body []byte) string {
	h := sha256.Sum256(body)
	hash := hex.EncodeToString(h[:])
	return hash
}
