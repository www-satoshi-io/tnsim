# tnsim — build, check and package. Needs Go 1.24 or newer (or use `make image`, which needs only Docker).
GO      ?= go
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
IMAGE   ?= tnsim:$(VERSION)
# Builder image of `make image`; any image with Go >= 1.24 works.
GO_IMAGE ?= golang:1.24

.PHONY: build fmt vet test selftest usedup-test image clean

build:
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o tnsim .

# Fails when a file is not gofmt-formatted.
fmt:
	@out="$$(gofmt -l .)"; [ -z "$$out" ] || { echo "not gofmt-formatted:"; echo "$$out"; exit 1; }

vet:
	$(GO) vet ./...

# The golden checks against captures from a real Teranode, plus unit tests.
test:
	$(GO) test ./...

# End to end on this machine, without Kafka: a short load, every transaction fetched and re-hashed by `tnsim probe`,
# every block verified from the archive files.
selftest: build
	./scripts/selftest.sh ./tnsim
	SET=D ./scripts/selftest.sh ./tnsim

# Chains running out of value: worn chains must be retired, and a load on a set too small for it must end itself
# cleanly, also on a set of two chains.
usedup-test: build
	./scripts/usedup-test.sh ./tnsim

image:
	docker build --build-arg GO_IMAGE=$(GO_IMAGE) --build-arg VERSION=$(VERSION) -t $(IMAGE) .

clean:
	rm -f tnsim
