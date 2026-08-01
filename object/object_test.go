package object

import (
	"bytes"
	"os"
	"testing"
)

func TestDiskStore(t *testing.T) {
	uploadDir := "./uploads"
	path := uploadDir + "/test"
	diskStore := NewDiskStore(path)
	t.Cleanup(func() {
		os.RemoveAll(uploadDir)
	})

	data := bytes.NewReader([]byte("Hello"))

	rec, err := diskStore.Put(data)
	if err != nil {
		t.Errorf("expected object<%s> to be created: %v", rec.ObjectID, err)
	}

	if _, err = diskStore.Open(rec.ObjectID); err != nil {
		t.Errorf("expected object<%s> to be opened: %v", rec.ObjectID, err)
	}

	if !diskStore.Exists(rec.ObjectID) {
		t.Errorf("expected object<%s> to exist", rec.ObjectID)
	}

	if err = diskStore.Delete(rec.ObjectID); err != nil {
		t.Errorf("expected object<%s> to be deleted: %v", rec.ObjectID, err)
	}

	if diskStore.Exists(rec.ObjectID) {
		t.Errorf("expected object<%s> to not exist", rec.ObjectID)
	}
}
