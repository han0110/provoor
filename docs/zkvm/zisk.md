# ZisK

`zkvm: zisk` selects this zkVM.

## Examples

| Example file                           | Hosts and GPUs                                                                 | zkVM version  |
| -------------------------------------- | ------------------------------------------------------------------------------ | ------------- |
| `examples/zisk-4x4.example.yaml`       | four hosts with four GPUs each, one worker per host, the coordinator on node 1 | `1.4.0-alpha` |
| `examples/zisk-2x4.example.yaml`       | nodes 1 and 2 with four GPUs each, the coordinator on node 1                   | `1.4.0-alpha` |
| `examples/zisk-1x1-local.example.yaml` | GPU 0 of the local Docker daemon, which also runs the coordinator              | `1.4.0-alpha` |

Each example sets `config.minimal_memory: true`, which lowers the heap of a worker.

## Up and down

`up` runs these steps in order and stops at the first failure, such as a vk mismatch. A running container with the same specification stays as it is. A running container with another specification stops `up` with an error, so run `down` first to apply a change.

| Step                                                                | Host              | Container                                                | Touches                                                            |
| ------------------------------------------------------------------- | ----------------- | -------------------------------------------------------- | ------------------------------------------------------------------ |
| 1. Pull the cluster image and read the host facts                   | every host        | `provoor-facts`                                          |                                                                    |
| 2. Download the proving key and build its const-trees, when missing | each worker host  | `zisk-proving-key-setup-probe`, `zisk-proving-key-setup` | writes `provoor-zisk-proving-key-<zkvm_version>`                   |
| 3. Compile each guest in turn and check its vk                      | each worker host  | `zisk-program-setup`                                     | writes `provoor-zisk-cache-<zkvm_version>`                         |
| 4. Start the coordinator and wait for its ports                     | coordinator host  | `zisk-coordinator`                                       | reads `provoor-zisk-cache-<zkvm_version>`, ports 7000, 50051, 7002 |
| 5. Start the worker and wait for its registration                   | each worker host  | `zisk-worker`                                            | reads both volumes, the GPUs of `workers[].gpu`                    |
| 6. Start the telemetry sidecars                                     | each sidecar host | `provoor-dcgm-<host>`, `provoor-node-<host>`             | ports 9401, 9402                                                   |

- `up` skips steps 2 and 3 on a host where `zisk-worker` runs, because the setup needs the GPUs that the worker holds.
- The proving key setup writes the marker file `.provoor-complete` last. A volume without the marker is emptied and set up again.

`down` removes the workers, the coordinator, and the sidecars. It keeps both volumes and the journald logs, so the next `up` skips the proving-key download. `down --volumes` also removes both volumes.

## Image

- `dockers/zkvm/Dockerfile.zisk` installs the `cargo_zisk_linux_amd64` release archive of ZisK under `/root/.zisk`.
- It overlays `zisk-worker-gpu` and `zisk-coordinator` from han0110/zisk `a5e6dd67`, which serves the health endpoint and reports the per task timings.
- It builds `zisk-supervisor` from `cmd/zisk-supervisor`.

## Ports

| Port  | Service                       | Bound to                                             |
| ----- | ----------------------------- | ---------------------------------------------------- |
| 7000  | coordinator client API (gRPC) | published on every interface of the coordinator host |
| 50051 | coordinator cluster API       | published on every interface of the coordinator host |
| 7002  | supervisor restart requests   | published on every interface of the coordinator host |
| 7001  | worker health endpoint        | loopback, the worker runs under the host network     |

## Containers

| Container                      | Role                                                                                 | Restart policy              |
| ------------------------------ | ------------------------------------------------------------------------------------ | --------------------------- |
| `zisk-coordinator`             | `zisk-coordinator` under `zisk-supervisor`                                           | on-failure                  |
| `zisk-worker`                  | `zisk-worker-gpu` under `mpirun` over the selected GPUs, with a health check         | on-failure                  |
| `zisk-proving-key-setup`       | one-off, downloads the proving key and builds its const-trees                        | none, removed after the run |
| `zisk-program-setup`           | one-off per guest per host, `cargo-zisk-dev-gpu program-setup`                       | none, removed after the run |
| `zisk-proving-key-setup-probe` | one-off, checks the marker file in the proving key volume                            | none, removed after the run |
| `provoor-facts`                | one-off on every host, reads the CPU, NUMA node, and GPU counts and the ports in use | none, removed after the run |

## Volumes

| Volume                                    | Mount point              | Holds                                                                                                                                                                                                                                                                    |
| ----------------------------------------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `provoor-zisk-proving-key-<zkvm_version>` | `/root/.zisk/provingKey` | the proving key from `https://storage.googleapis.com/zisk-setup/zisk-provingkey-<zkvm_version>.tar.gz`, or `zisk-provingkey-<zkvm_version>-blake3.tar.gz` for 1.3.x, const-trees, and the marker file `.provoor-complete`, mounted writable in the worker and setup jobs |
| `provoor-zisk-cache-<zkvm_version>`       | `/root/.zisk/cache`      | registered ELFs, ROM setup, and assembly emulators, addressed by ELF hash, mounted in the coordinator, the worker, and the program setup                                                                                                                                 |

## Configuration

[Configuration](../configuration.md#cluster-configuration) lists the main keys every zkVM shares.

| Key                             | Default                                            | Meaning                                                                                      |
| ------------------------------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `workers[].ssh`                 | local daemon                                       | one worker entry per host, the CLI rejects a duplicate host                                  |
| `workers[].gpu.device_ids`      | required                                           | the GPU device request and `--compute-capacity` of 10 per GPU, the CLI rejects a repeated id |
| `config.shm_size_gb`            | `64`                                               | `/dev/shm` size of the worker and program setup containers                                   |
| `config.mpi_np`                 | `1`                                                | `mpirun -np`                                                                                 |
| `config.mpi_numa_ppr`           | `mpi_np` divided by the NUMA node count, minimum 1 | `-map-by ppr:<n>:numa`                                                                       |
| `config.mpi_threads`            | unset                                              | `RAYON_NUM_THREADS` per rank                                                                 |
| `config.max_streams`            | unset                                              | `--max-streams`                                                                              |
| `config.number_threads_witness` | unset                                              | `--number-threads-witness`                                                                   |
| `config.max_witness_stored`     | unset                                              | `--max-witness-stored`                                                                       |
| `config.minimal_memory`         | `false`                                            | `--minimal-memory`                                                                           |
| `config.cpu_mops`               | `false`                                            | `--cpu-mops`                                                                                 |

## Budgets

| Budget                      | Value                                         | Covers                                                                                |
| --------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------- |
| coordinator ready           | 120 s                                         | ports 7000, 50051, and 7002 open after the start                                      |
| worker registration         | 300 s                                         | the `Registration accepted` line in the worker log                                    |
| setup job                   | 600 s                                         | the guest setup RPC the forwarder runs                                                |
| cluster ready after restart | 300 s                                         | the register retries and, separately, the setup retries after the coordinator restart |
| register RPC                | 60 s                                          | one register attempt                                                                  |
| restart request             | 30 s                                          | the request to the supervisor                                                         |
| aggregation                 | 600 s                                         | `phase3_timeout_seconds`, counted from the first worker to finish                     |
| submit retry                | 5 s                                           | the pause between refused submissions                                                 |
| worker health check         | every 30 s, 10 s timeout, 10 min start period | kills the ranks on an unrecoverable verdict or 19 failures in a row after an answer   |

## Behavior

- One worker container per host spans the GPUs its `gpu` selects. It advertises 10 compute units per GPU, and the coordinator holds a job until 10 units per deployed GPU are ready.
- The coordinator replays each guest setup to every worker that registers, and two setups in a row corrupt the earlier guest. Each forwarder therefore asks the supervisor on port 7002 to end the coordinator before it registers, and the restart policy starts the replacement.
- The restart count of `zisk-coordinator` climbs by one per forwarder start as well as per failure.
- The supervisor sends SIGTERM at once and SIGKILL 5 s later. A requested end with a clean exit reports 1, so the restart policy starts the replacement. A coordinator that fails on its own carries its own exit code, and a signaled one reports 128 plus the signal.
- `serve` restarts the coordinator, registers the ELF, and runs the guest setup before the warmup proof. The setup reads the cache, so the ROM and assembly generation stays outside a benchmark run.
- `serve` reads `proof_start` and `tasks` off the `ExecutionStats` of every prove job, and `proof_timings` and the coordinator and worker stamps off each task. The fields make the `pipeline` of the metric line, one bar per witness build, per stage 1 contribution, per proof, and per root step of the contributions phase. A coordinator that reports no proof start, no task, or no record leaves it out.
- The readiness wait returns at once, and the submit retry loop waits out a cluster that refuses the job.

## Security

- The coordinator container publishes ports 7000, 50051, and 7002 on every interface of the coordinator host.
- The supervisor ends the coordinator for anyone who sends `restart` to port 7002.
