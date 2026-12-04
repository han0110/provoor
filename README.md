# Provoor

zkVM proving clusters as [Benchmarkoor](https://github.com/ethpandaops/benchmarkoor) targets.

## Overview

Provoor deploys a ZisK or OpenVM proving cluster on GPU hosts and lets benchmarkoor benchmark it like an execution client.

- `provoor up` and `down` deploy and remove the cluster, one coordinator plus GPU workers, on Docker daemons over SSH.
- `provoor serve` is the JSON-RPC forwarder that benchmarkoor starts as a client container. It proves each block on the cluster and verifies the proof against the guest verifying key.
- `provoor estimate` and `profile` execute the guest in an [ere-server](https://github.com/eth-act/ere) container and record what each test costs.

The `benchmarkoor` submodule is a [fork](https://github.com/han0110/benchmarkoor) with `provoor` as a client target.

```mermaid
flowchart LR
    subgraph deployment
        cluster["zkVM distributed prover"]
    end

    subgraph benchmark
        benchmarkoor["benchmarkoor"]
        provoor["provoor"]
        benchmarkoor -- "engine_proveStatelessValidator" --> provoor
        provoor -- "send proof request" --> cluster
    end

    subgraph publish
        benchmarkoor_ui["benchmarkoor UI"]
    end

    benchmark -- "/results" --> publish

    user -- "1. provoor up / down" --> deployment
    user -- "2. benchmarkoor run" --> benchmark
    user -- "3. benchmarkoor generate*" --> publish
```

## Documentation

- [Usage](docs/usage.md) - each command, its flags, and its output
- [Configuration](docs/configuration.md) - `.env` and the cluster configuration
- [ZisK](docs/zkvm/zisk.md) and [OpenVM](docs/zkvm/openvm.md) - containers, volumes, ports, and prover settings
- [Publish results](docs/publish-to-gh-page.md) - the results site
- [Development](docs/development.md) - build, test, layout, and images

## Quick start

```sh
git clone --recursive https://github.com/han0110/provoor.git && cd provoor
make build
scripts/build.sh benchmarkoor
cp .env.example .env   # fill in the rig hosts
scripts/provoor.sh up --config examples/<zkvm>-2x4.example.yaml
scripts/benchmarkoor.sh run --config benchmarkoor/examples/provoor/<zkvm>-eest-v21.0.7-30M.example.yaml
scripts/provoor.sh down --config examples/<zkvm>-2x4.example.yaml
```

`<zkvm>-2x4` deploys nodes 1 and 2 with four GPUs each, and the run examples read the metrics of these two nodes. `<zkvm>-1x1-local` deploys one GPU on the local Docker daemon and needs no `.env`.

The cluster and forwarder ports have no authentication, so keep the hosts on a private network.

## Development

```sh
make build
make lint test
```

`make help` lists each target. [docs/development.md](docs/development.md) has the details.

## License

MIT. Read [LICENSE](LICENSE).

## Contributing

Open a pull request against `main` with a [Conventional Commits](https://www.conventionalcommits.org) title, such as `fix: retry a refused submission`. Run `make lint test` before you push.
