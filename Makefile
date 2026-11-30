DIST_DIR ?= dist

.PHONY: test race vet build-all

test:
	CGO_ENABLED=0 go test ./...

race:
	CGO_ENABLED=1 go test -race ./...

vet:
	CGO_ENABLED=0 go vet ./...

build-all:
	mkdir -p "$(DIST_DIR)"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$(DIST_DIR)/edgelink-linux-amd64" ./cmd/edgelink
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o "$(DIST_DIR)/edgelink-linux-arm64" ./cmd/edgelink
	CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -trimpath -ldflags="-s -w" -o "$(DIST_DIR)/edgelink-linux-armv7" ./cmd/edgelink
