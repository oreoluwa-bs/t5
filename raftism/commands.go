package raftism

import (
	"encoding/json"
	"log"
)

type Command struct {
	Op          string `json:"op"`
	Key         string `json:"key"`
	Body        []byte `json:"body"`
	ContentType string `json:"content_type"`
}

func Encode(cmd Command) []byte {
	data, err := json.Marshal(cmd)
	if err != nil {
		log.Fatal(err)
	}

	return data
}

func decode(data []byte) Command {
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		log.Fatal(err)
	}

	return c
}
