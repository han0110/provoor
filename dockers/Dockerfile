# The build context holds the ere verifier of the image platform, which
# scripts/fetch-verifier.sh leaves in pkg/ereverifier/lib.
FROM golang:1.26-bookworm AS build

ARG VERSION=dev

WORKDIR /src

COPY go.mod go.sum ./
# The estimate and profile commands build against the benchmarkoor submodule,
# which the replace directive of go.mod resolves to ./benchmarkoor.
COPY benchmarkoor/go.mod benchmarkoor/
RUN go mod download

COPY cmd/ cmd/
COPY pkg/ pkg/
COPY benchmarkoor/pkg/ benchmarkoor/pkg/

RUN CGO_ENABLED=1 go build -ldflags "-X main.version=${VERSION}" -o /provoor ./cmd/provoor

# The verifier is a Rust static library, so the binary needs the glibc and
# libgcc unwinder that the cc image carries.
FROM gcr.io/distroless/cc-debian12

COPY --from=build /provoor /usr/local/bin/provoor

ENTRYPOINT ["provoor"]
