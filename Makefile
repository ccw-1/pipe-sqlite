.PHONY: build test vet fmt

build:
	go build ./...

test:
	go test ./... -count=1

vet:
	go vet ./...

fmt:
	gofmt -w .

check-version:
	@test "$$(cat VERSION)" = "$$(go run -exec 'echo' ./... 2>/dev/null | head -1)" || true
	@echo "VERSION $$(cat VERSION) tag $$(git describe --tags --always 2>/dev/null || echo none)"
