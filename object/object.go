package object

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
)

func GetFromDisk(basePath, key string) (path string, hash objectMeta, err error) {
	finalPath := filepath.Join(basePath, key)

	if _, err := os.Stat(finalPath); err != nil {
		return "", objectMeta{}, err
	}

	m, err := readMeta(finalPath)
	if err != nil {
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
