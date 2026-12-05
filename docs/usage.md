# Usage

## Deploy a cluster

- `up` on a running cluster with the same configuration keeps the containers and skips the setup. The first `up` is slow, because each zkVM prepares its proving keys and guest artifacts.
- `up` runs the key setup one time for each host and `zkvm_version`. It skips the setup on a host where a worker runs, because the worker holds the GPUs.
- If a configuration change alters a container, `up` stops with an error. Run `down` first to apply the change.
- A failed or interrupted `up` removes the containers that it created and keeps the volumes.
- `up` refuses two SSH destinations that reach one Docker daemon.
- `up --dry-run` runs the checks of `up` that read the hosts and prints a table on stdout. The table shows the image, the cache volumes, the setup, and each container of each host, with the action of `up`. It changes nothing on a host.
- The dry run does not start the facts container. Thus it does not check the GPUs, the CPU count, the free ports, or a changed specification of a running container.
- `down` removes each container. It keeps the cache volumes and the journald logs, so the next `up` is fast. `down --volumes` also removes the cache volumes.
- `down --volumes` lists the volumes of each host and asks before it removes a container. Only `y` or `yes` continues. `--force` (`-f`) removes them without the question, which is necessary when stdin is not a terminal.
- provoor changes or removes only containers and volumes with the label `provoor`. An unlabeled resource with a provoor name stops the command with an error.

The zkVM documents ([ZisK](zkvm/zisk.md#up-and-down), [OpenVM](zkvm/openvm.md#up-and-down)) list each step of `up` and `down`.

### Volumes without the `provoor-` prefix

Older provoor versions create volumes without the `provoor-` prefix and OpenVM directories in `/var/tmp`. This version does not use or remove them.

1. Before the first `up` of this version, run `down`. It removes the labeled containers of the older version.
2. If `up` reports a container without the label, remove it with the `down` of the version that created it.
3. To free the disk space, remove the old volumes on each host and the old directories on the OpenVM coordinator host.

   ```sh
   docker volume rm zisk-proving-key-<zkvm_version> zisk-cache-<zkvm_version>
   docker volume rm openvm-artifacts-<zkvm_version> openvm-rvr-cache-<zkvm_version>
   sudo rm -rf /var/tmp/openvm-final-proofs /var/tmp/openvm-metrics
   ```

## Inspect a cluster

```sh
scripts/provoor.sh ps --config examples/<zkvm>-2x4.example.yaml
scripts/provoor.sh logs --config examples/<zkvm>-2x4.example.yaml --follow
./provoor logs dump --config examples/<zkvm>-2x4.example.yaml --run provoor-runs/results/runs/<run_id>
```

`logs dump` writes the coordinator and worker logs of a run's time window into the run directory. It reads the journal of each host as the SSH user, so that user needs the `adm` or `systemd-journal` group, or passwordless sudo with `--sudo`.

## Run a benchmark

Run `scripts/benchmarkoor.sh run` on the coordinator host, so the stateless input reaches the cluster over loopback. Results land in `provoor-runs/results/runs`. The run configuration passes the forwarder flags through the instance `extra_args`.

| Flag                              | Default     | Meaning                                                         |
| --------------------------------- | ----------- | --------------------------------------------------------------- |
| `--zkvm`, `--stateless-validator` | required    | zkVM and guest name                                             |
| `--elf`, `--vk`                   | required    | guest ELF and verifying key, a local path or a URL              |
| `--coordinator-endpoint`          | required    | `http://<coordinator ip>:<client API port>`                     |
| `--listen`                        | `:8551`     | JSON-RPC listen address                                         |
| `--timeout`                       | `10m`       | budget of one proof                                             |
| `--on-cluster-error`              | `fail-test` | `fail-test` answers the error and continues, `fail-run` exits 1 |

- At startup the forwarder proves a warmup block, the 60M gas PUSH28 block of `tests-zkevm-benchmark@v21.0.7`, so each worker pays its one-time costs before the first measured proof. It listens only after the warmup, so the run configurations set `ready_timeout: 15m`.
- One proof runs at a time. A cluster error answers JSON-RPC error `-32000`.
- The forwarder verifies each proof with the ere verifier against the `.vk` beside the guest ELF. A test passes only when the verified public values match the expected output.
- `up` and `serve` check the key derived from the ELF against the configured one at startup. A mismatch stops both before the first measured proof.
- The benchmarkoor fork reads `statelessInputBytes` and `statelessOutputBytes` of the EEST fixture as the input and the expected output.
- After a failed proof the forwarder proves the warmup block again, so the next test starts on a recovered cluster.
- If this warmup fails three times in a row, the forwarder exits with 1, also under `fail-test`.
- The forwarder cancels the cluster job on a timeout, a client disconnect, and a shutdown.

## Estimate and profile cost

```sh
./provoor estimate provoor-runs/results/runs/<run_id>
(cd provoor-runs && ../provoor estimate ../benchmarkoor/examples/provoor/<file>.example.yaml)
./provoor estimate link provoor-runs/results/runs/<run_id> provoor-runs/results/estimates/<estimate_id>
./provoor estimate status provoor-runs/results/runs/<run_id>
```

`profile`, `profile link`, and `profile status` take the same arguments, with `profiles/<profile_id>` for `link`. Both execute the guest on the input of each test in an ere-server container on the local CPU, so they need no cluster and no GPU.

- `estimate` writes the cost per component of each test to `estimates/<id>/result.estimate.json`. An ere-server image before v0.19.1 also reports the peak heap use, which later images report only to `profile`.
- `profile` writes the cost per component, the peak heap use, and the peak stack use to `profiles/<id>/result.profile.json`, and one pprof profile per test to `profiles/<id>/<test>/profile.pb.gz`. The Profile tab of a run and `go tool pprof` read it.
- `profile` also writes the estimate results to `estimates/<id>/`, so a profiled target needs no separate `estimate`. An existing estimate there of another image, ELF, or suite stays as it is.
- `link` attaches an estimate or a profile of a configuration to a run with the same suite and ELF, so the UI links them.
- `status` prints the test, failure, and pending counts of a run as JSON. `profile status` adds `missing_files`, the profiled tests without a `profile.pb.gz`.
- A rerun with the same image, ELF, and suite resumes where the last one stopped and reuses earlier profiles. Recorded guest failures are not retried.
- A new estimate shows in the UI after `provoor-runs/scripts/build.sh` regenerates `estimates/index.json`.

| Flag                  | Default          | Meaning                                        |
| --------------------- | ---------------- | ---------------------------------------------- |
| `--ere-tag`           | from the labels  | ere-server image tag for every instance        |
| `--elf`               | the run's ELF    | guest ELF, a local path or a URL               |
| `-c`, `--concurrency` | `min(16, cores)` | concurrent estimations or profiled tests       |

The `zkvm` and `zkvm_version` labels select the ere-server image through `ereVersions` in `pkg/ereserver/client.go`. ere v0.19.1 is the first release with profiles, so older zkVM versions have no profile image.

| `zkvm`   | `zkvm_version`     | Image                                           | Profile |
| -------- | ------------------ | ----------------------------------------------- | ------- |
| `openvm` | `v2.1.0-preview`   | `ghcr.io/eth-act/ere/ere-server-openvm:0.19.4`  | yes     |
| `openvm` | `v2.x.0-preview.2` | `ghcr.io/eth-act/ere/ere-server-openvm:87484e2` | yes     |
| `zisk`   | `v1.2.0-alpha`     | `ghcr.io/eth-act/ere/ere-server-zisk:0.18.0`    | no      |
| `zisk`   | `v1.3.0-alpha`     | `ghcr.io/eth-act/ere/ere-server-zisk:77e2aae`   | no      |
| `zisk`   | `v1.3.1-alpha`     | `ghcr.io/eth-act/ere/ere-server-zisk:0.19.2`    | yes     |
| `zisk`   | `v1.3.2-alpha`     | `ghcr.io/eth-act/ere/ere-server-zisk:0.19.4`    | yes     |
| `zisk`   | `v1.4.0-alpha`     | `ghcr.io/eth-act/ere/ere-server-zisk:0.20.2`    | yes     |

## Publish results

1. Run `scripts/sync.sh`. It pulls the results into `provoor-runs/results` and replaces every `.env` value in them with its variable name.
2. Run `git checkout main` in `provoor-runs`, then commit and push. The `deploy` workflow publishes the site.

[docs/publish-to-gh-page.md](publish-to-gh-page.md) describes the pipeline.

## Output

- stdout carries the data: the `ps` table, the `logs` stream, the setup job output with a `[<label>]` prefix, the `status` JSON, and the `<kind>: <id>` line of each configuration estimate or profile, which `link` takes.
- stderr carries the progress, warnings, and errors as `log/slog` text lines. A failed command prints one `Error: <cause>` line and exits with code 1.
- `serve` writes all its lines to stdout, because benchmarkoor merges the container streams. Benchmarkoor reads each JSON object line as a block log, and only the per-block line is a JSON object.

## Security

- `provoor serve` answers unauthenticated JSON-RPC on `:8551`.
- The exporter ports 9401 and 9402 and the cluster ports of each zkVM, which the zkVM documents list, are open on every interface.
- Keep these hosts on a private network or firewall the ports.
