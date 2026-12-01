DIST_DIR ?= dist
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
ARCHES := amd64 arm64 armv7

.PHONY: test race vet build-all static-check package-all clean

test:
	CGO_ENABLED=0 go test ./...

race:
	CGO_ENABLED=1 go test -race ./...

vet:
	CGO_ENABLED=0 go vet ./...

build-all:
	mkdir -p "$(DIST_DIR)"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o "$(DIST_DIR)/edgelink-linux-amd64" ./cmd/edgelink
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o "$(DIST_DIR)/edgelink-linux-arm64" ./cmd/edgelink
	CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -trimpath -ldflags="$(LDFLAGS)" -o "$(DIST_DIR)/edgelink-linux-armv7" ./cmd/edgelink

static-check: build-all
	@for arch in $(ARCHES); do \
		binary="$(DIST_DIR)/edgelink-linux-$$arch"; \
		file "$$binary" | grep -q "statically linked" || { echo "not statically linked: $$binary"; exit 1; }; \
		if readelf -d "$$binary" 2>/dev/null | grep -q NEEDED; then \
			echo "dynamic dependencies found: $$binary"; exit 1; \
		fi; \
		echo "static OK: $$binary ($$(du -h "$$binary" | cut -f1))"; \
	done

package-all: static-check
	@mkdir -p "$(DIST_DIR)"
	@rm -f "$(DIST_DIR)/SHA256SUMS"
	@for arch in $(ARCHES); do \
		stage="$(DIST_DIR)/edgelink-$(VERSION)-linux-$$arch"; \
		rm -rf "$$stage"; \
		mkdir -p "$$stage/deploy"; \
		cp "$(DIST_DIR)/edgelink-linux-$$arch" "$$stage/edgelink"; \
		chmod 0755 "$$stage/edgelink"; \
		cp deploy/install.sh "$$stage/deploy/install.sh"; \
		cp -R deploy/systemd deploy/openrc "$$stage/deploy/"; \
		cp examples/basic-config.json "$$stage/config.example.json"; \
		cp README.md "$$stage/README.md"; \
		tar -C "$(DIST_DIR)" -czf "$(DIST_DIR)/edgelink-$(VERSION)-linux-$$arch.tar.gz" "edgelink-$(VERSION)-linux-$$arch"; \
		rm -rf "$$stage"; \
		(cd "$(DIST_DIR)" && sha256sum "edgelink-$(VERSION)-linux-$$arch.tar.gz" >>SHA256SUMS); \
		echo "packaged: $(DIST_DIR)/edgelink-$(VERSION)-linux-$$arch.tar.gz"; \
	done

clean:
	rm -rf "$(DIST_DIR)"
