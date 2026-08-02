BINARY := t5

.PHONY: build run test vet fmt clean cluster-start cluster-stop

build:
	go build -o $(BINARY) ./cmd

run:
	go run ./cmd -addr=:8001 -raft-port=:9001 -raft-peers=:9002,:9003 -peers=:8002,:8003

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd coordinator object raftism

clean:
	rm -f $(BINARY)
	rm -rf uploads

cluster-start:
	./$(BINARY) -addr=:8001 -raft-port=:9001 -raft-peers=:9002,:9003 -peers=:8002,:8003 > node1.log 2>&1 &
	./$(BINARY) -addr=:8002 -raft-port=:9002 -raft-peers=:9001,:9003 -peers=:8001,:8003 > node2.log 2>&1 &
	./$(BINARY) -addr=:8003 -raft-port=:9003 -raft-peers=:9001,:9002 -peers=:8001,:8002 > node3.log 2>&1 &

cluster-stop:
	-pkill -f "$(BINARY) -addr=:800" || true
