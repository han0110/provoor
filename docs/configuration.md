# Configuration

## zkVMs

| zkVM   | `zkvm`   | Client API port | Document                                   |
| ------ | -------- | --------------- | ------------------------------------------ |
| ZisK   | `zisk`   | 7000            | [docs/zkvm/zisk.md](zkvm/zisk.md)     |
| OpenVM | `openvm` | 3000            | [docs/zkvm/openvm.md](zkvm/openvm.md) |

## Environment variables

The tracked `*.example.yaml` templates hold `${...}` placeholders instead of real hosts. `scripts/provoor.sh` and `scripts/benchmarkoor.sh` fill them from `.env`, which git ignores, and an unset variable stops them.

| Variable                                | Set it to                                                | Used by                                       |
| --------------------------------------- | -------------------------------------------------------- | --------------------------------------------- |
| `NODE<n>_SSH`                           | SSH destination of node n, or a `~/.ssh/config` alias    | `provoor up`, `down`, `ps`, `logs`            |
| `NODE<n>_IP`                            | private IP of node n                                     | cluster wiring and the benchmark metrics      |
| `COORDINATOR_IP`                        | private IP of the coordinator node                       | the forwarder in the benchmark configurations |
| `COORDINATOR_SSH`, `REMOTE_RESULTS_DIR` | SSH destination and results directory of the coordinator | `scripts/sync.sh`                             |
| `NODE<n>_HOST`, `NODE<n>_HOSTNAME`      | public domain and short hostname of node n               | `scripts/desensitize.sh` only                 |

`scripts/sync.sh` replaces each `.env` value in the synced results with its variable name. Set every value that can appear in a log, so published results carry no rig address.

## Cluster configuration

The files in `examples/` are commented templates. An unknown key stops each command with an error.

| Key                                  | Meaning                                                                                                       |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `zkvm`, `zkvm_version`               | zkVM and its release, which also picks the image tag                                                          |
| `image`, `image_tag`                 | cluster image, `ghcr.io/han0110/provoor/<zkvm>:<zkvm_version>` unless set, for example a local registry build |
| `verbose`                            | container log level, 0 info, 1 debug, 2 trace                                                                 |
| `guests[].elf`, `.vk`                | guest ELF and verifying key, a local path or a URL                                                            |
| `coordinator`                        | `ssh` destination (local daemon when omitted) and `ip` of the host                                            |
| `workers`                            | worker hosts and GPUs, see the zkVM document                                                                  |
| `telemetry.interval_ms`              | sample interval of the sidecars, 100 unless set                                                               |
| `telemetry.sidecars`                 | `dcgm-exporter` (port 9401) and `node-exporter` (port 9402) hosts                                             |
| `telemetry.sidecars[].nv_hostengine` | `host:port` of the host's `nv-hostengine`, such as `127.0.0.1:5555` on hosts that run `nvidia-dcgm.service`   |
| `config`                             | prover settings, see the zkVM document                                                                        |
