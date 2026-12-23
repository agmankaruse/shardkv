.PHONY: build test integration check
build:
	go build -o bin/shardkv ./cmd/shardkv

test:
	go test -race -count=1 ./...

integration: build
	python3 scripts/cluster_test.py ./bin/shardkv

check: test integration
	go vet ./...
