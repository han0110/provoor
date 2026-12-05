.PHONY: help build test lint fmt tidy docker-build

VERIFIER := pkg/ereverifier/lib/libere_verifier_c.a

## help: Show this help message
help:
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@sed -n 's/^##//p' $(MAKEFILE_LIST) | column -t -s ':' | sed 's/^/ /'

## build: Build the provoor binary into the repository root
build: $(VERIFIER)
	scripts/build.sh provoor

## test: Run the Go tests with the race detector
test: $(VERIFIER)
	go test -race -timeout 10m ./...

## lint: Run golangci-lint v2.14.0 on the changes since the merge base with origin/main
lint: $(VERIFIER)
	golangci-lint run --new-from-merge-base=origin/main

## fmt: Format the Go code with the formatters of .golangci.yml
fmt:
	golangci-lint fmt

## tidy: Tidy the Go modules
tidy:
	go mod tidy

## docker-build: Build the provoor image from dockers/Dockerfile
docker-build: $(VERIFIER)
	docker build -f dockers/Dockerfile .

# cgo links the ere verifier. A change of the script or of the pin in zkvm-version.json fetches it again.
$(VERIFIER): scripts/fetch-verifier.sh zkvm-version.json
	scripts/fetch-verifier.sh
	@touch $@
