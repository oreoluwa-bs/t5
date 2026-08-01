package raftism

import (
	"encoding/json"
)

type Command struct {
	Op               string   `json:"op"`
	ObjectKey        string   `json:"object_key"`
	ObjectID         string   `json:"object_id"`
	Size             int64    `json:"size"`
	ReplicaLocations []string `json:"replica_locations"`
	ContentType      string   `json:"content_type"`
	Checksum         string   `json:"checksum"`
}

func Encode(cmd Command) ([]byte, error) {
	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}

	return data, nil
}

func decode(data []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return Command{}, err
	}

	return c, nil
}
