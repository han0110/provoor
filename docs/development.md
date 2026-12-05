# Development

The build needs Go 1.26.11 or later and a C compiler for the cgo link of the ere verifier. Cluster hosts need SSH access and Docker with the NVIDIA container runtime. `make help` lists the targets.

| Target                | Runs                                                                         |
| --------------------- | ---------------------------------------------------------------------------- |
| `make build`          | `scripts/build.sh provoor`, which builds `./provoor`                         |
| `make test`           | `go test -race -timeout 10m ./...`                                           |
| `make lint`           | golangci-lint v2.14.0 on the changes since the merge base with `origin/main` |
| `make fmt`            | the formatters of `.golangci.yml`                                            |
| `make tidy`           | `go mod tidy`                                                                |
| `make docker-build`   | the provoor image from `dockers/Dockerfile`                                  |

- `make build`, `make test`, and `make lint` download the pinned ere verifier when it is missing or when `zkvm-version.json` changes. A stale verifier rejects the proofs of a current cluster.
- `zkvm-version.json` holds the ere version with the digests of its verifier archives, and the zkVM version of each cluster image. `scripts/fetch-verifier.sh` and the `publish-zkvm-image` workflow read it with `jq`.
- The `ere` entry is a release tag or a full commit of the ere master branch. A commit downloads the artifact of the ere `release-bindings` workflow, which needs an authenticated `gh`.
- `make docker-build` links the fetched verifier into the binary of the image, so the host must have the platform of the image.
- `scripts/build.sh benchmarkoor` force-resets the submodules, so it discards uncommitted work in them.
- `go test ./pkg/deploy/ -tags dockergpu -timeout 10m` runs the real exporters on an idle local GPU. CI does not run it.
- `golangci-lint run ./...` lints the full tree.

## Layout

- `cmd/provoor` holds the CLI, one file per command. `cmd/zisk-supervisor` is PID 1 of the ZisK coordinator container.
- `pkg/deploy` holds the shared cluster configuration and the engine of `up`, `down`, `ps`, and `logs`. `pkg/docker` manages the labeled containers and volumes.
- `pkg/zisk` and `pkg/openvm` hold what differs between the two zkVMs.
- `pkg/prove` runs and measures one proof, and `pkg/serve` is the JSON-RPC forwarder.
- `pkg/estimate`, `pkg/ereserver`, and `pkg/ereverifier` hold `estimate`, `profile`, and the cgo verifier.

## Images

| Image                             | Built from                       | Published by                                                   |
| --------------------------------- | -------------------------------- | -------------------------------------------------------------- |
| `ghcr.io/han0110/provoor/provoor` | `dockers/Dockerfile`             | `.github/workflows/release.yaml` on each release               |
| `ghcr.io/han0110/provoor/zisk`    | `dockers/zkvm/Dockerfile.zisk`   | `.github/workflows/publish-zkvm-image.yaml` on manual dispatch |
| `ghcr.io/han0110/provoor/openvm`  | `dockers/zkvm/Dockerfile.openvm` | `.github/workflows/publish-zkvm-image.yaml` on manual dispatch |

To add a zkVM, follow an existing one. It needs a `pkg/<zkvm>` package, a Dockerfile, examples, run configurations, and a document under `docs/zkvm`. The pinned ere version must verify its proofs.

## Pull requests

CI checks the title, `go mod tidy`, the lint, the tests with the race detector, the spelling with typos, the Docker build, and govulncheck. release-please builds the changelog and the version from the titles.
