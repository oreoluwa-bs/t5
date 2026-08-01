package object

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
)

type Receipt struct {
	ObjectID string
	Size     int64
	Checksum string
}

type Store interface {
	Put(reader io.Reader) (Receipt, error)
	Open(objectID string) (io.ReadCloser, error)
	Delete(ObjectID string) error
	Exists(ObjectID string) bool
}

type DiskStore struct {
	basePath string
}

func NewDiskStore(basePath string) *DiskStore {
	return &DiskStore{basePath: basePath}
}

func (d *DiskStore) Open(ObjectID string) (io.ReadCloser, error) {
	finalPath := d.objectPath(ObjectID)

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

func (d *DiskStore) Delete(ObjectID string) error {
	finalPath := d.objectPath(ObjectID)

	if _, err := os.Stat(finalPath); err != nil {
		return err
	}

	return os.Remove(finalPath)
}

func (d *DiskStore) Exists(ObjectID string) bool {
	finalPath := d.objectPath(ObjectID)
	if _, err := os.Stat(finalPath); err != nil {
		return false
	}

	return true
}

func (d *DiskStore) objectPath(ObjectID string) string {
	return filepath.Join(d.basePath, "objects", ObjectID)
}

func GetObjectHash(body []byte) string {
	h := sha256.Sum256(body)
	hash := hex.EncodeToString(h[:])
	return hash
}
