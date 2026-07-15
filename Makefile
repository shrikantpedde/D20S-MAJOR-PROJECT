.PHONY: build proto test test-integration coverage lint fmt-check docker-up docker-down clean

build:
CGO_ENABLED=0 go build -o bin/d2os ./cmd/node

proto:
protoc --go_out=gen --go-grpc_out=gen proto/gossip.proto
protoc --go_out=gen --go-grpc_out=gen proto/task.proto
protoc --go_out=gen --go-grpc_out=gen proto/membership.proto

test:
go test -race -coverprofile=coverage.out ./internal/... ./pkg/...

test-integration:
go test -tags=integration -race ./test/...

coverage:
go tool cover -html=coverage.out

lint:
golangci-lint run ./...

fmt-check:
gofmt -s -l . | grep -q . && exit 1 || exit 0

docker-up:
docker compose up --build -d

docker-down:
docker compose down

clean:
rm -rf bin coverage.out
