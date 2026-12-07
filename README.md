# gitlab-jacamar-plugin

A GitLab Runner **plugin executor** that fronts the
[Jacamar HPC custom executor](https://ecp-ci.gitlab.io/) under the Runner's
plugin-executor framework
([gitlab-runner MR 6705](https://gitlab.com/gitlab-org/gitlab-runner/-/merge_requests/6705)).

## Why this exists

HPC jobs need **independent timeouts for scheduling (queue wait) vs. execution**.

Jacamar's default `run` is `sbatch --wait`, which collapses both into one blocking
call — a job that queues for an hour then runs for twenty minutes can be killed by
a single "execution" timeout. GitLab's own docs confirm the enforced timeout runs
"regardless if a job is simply waiting in queue or running."

This plugin splits them. It maps the Runner's provider-style lifecycle onto
Jacamar's scheduler actions so the queue wait and the run get **separate budgets**:

| Runner phase | Jacamar action | Timeout |
|---|---|---|
| `Create` — **scheduling**: acquire + hold an allocation, return when RUNNING | `allocate` (bare `salloc`) | `scheduling_timeout` |
| `Connect` — **execution**: run the streamed script in the allocation | `reattach` | `execution_timeout` |
| `Delete` — **teardown**: release the allocation | `cancel` | `cleanup_timeout` |

Each phase is a distinct gRPC call the plugin wraps in its own
`context.WithTimeout`, so the two budgets are enforced independently regardless of
any single job timeout the Runner imposes.

## How it works

The plugin **implements the Runner's `ExecutorPlugin` interface directly** (it
imports `gitlab.com/gitlab-org/gitlab-runner/executors/plugin` and reuses its
`Handshake`/`ExecutorGRPCPlugin`/`Credentials`/`Spec`/`WorkloadOptions` types). It
does not run the custom-executor stage model; MR 6705 is a provider/fleeting-style
interface whose lifecycle already separates provisioning from execution — the
exact seam the two timeouts need.

Because the plugin *is* the executor, it synthesizes the environment contract
`jacamar-auth` expects and shells out to it once per phase:

- Job variables are re-exported `CUSTOM_ENV_*` (including `CI_JOB_TOKEN`), plus
  `CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION` / `_JOB_KEY` to select and key the
  scheduler action. The `CUSTOM_ENV_` prefix is mandatory — Jacamar reads these
  via `GetUserVars`, and the bare names fall through to the timeout-collapsing
  default action.
- Jacamar config is threaded to the `run`/`prepare` stages as base64-encoded TOML
  in the raw `JACAMAR_CI_CONFIG_STR` env var (those stages take no
  `--configuration` flag).
- `jacamar-auth` runs as a process-group leader with `Cancel`/`WaitDelay`, so a
  timeout kills the whole tree (sbatch/srun/monitors) instead of orphaning
  scheduler processes.

The execution phase (`Connect`) returns an `ExecutionStream`: the Runner writes
the job script into the stream and half-closes (`CloseWrite`); the plugin
accumulates the script to a file and launches `reattach` on that signal, because
`jacamar-auth` needs a complete script *file* rather than stdin. This requires
four small Runner-side edits — see
[docs/runner-connect-contract.md](docs/runner-connect-contract.md).

See [docs/architecture.md](docs/architecture.md) for the full design.

## Layout

- [`main.go`](main.go) — `plugin.Serve` using the Runner package's handshake.
- [`internal/executor`](internal/executor) — the `ExecutorPlugin` implementation:
  phase logic and per-phase timeout enforcement. The heart of the plugin.
  `jobconn.go` is the `Connect` `ExecutionStream`.
- [`internal/jacamar`](internal/jacamar) — the `jacamar-auth` subprocess driver
  (env contract, process-group kill).
- [`internal/session`](internal/session) — per-job state, keyed by `JobID`.
- [`internal/config`](internal/config) — config built from `plugin_config`
  `key=value` entries.
- [`cmd/slurm-harness`](cmd/slurm-harness) — drives the plugin against real
  jacamar + Slurm to prove the timeout split.
- [`deploy/slurm-harness`](deploy/slurm-harness) — a `docker compose` stack that
  runs that harness.
- [`docs/`](docs) — the runner-side Connect contract and architecture.
- [`examples/runner-config.toml`](examples/runner-config.toml) — sample
  `[runners.plugin]` block.

## Configure

Settings arrive in the Runner's free-form `plugin_config` `[]string` as
`key=value` entries (there is no structured Jacamar config block):

```toml
[runners.plugin]
  plugin_path   = "/opt/bin/jacamar-plugin"
  plugin_config = [
    "jacamar_auth_path=/opt/jacamar/bin/jacamar-auth",
    "jacamar_config=/etc/gitlab-runner/jacamar.toml",
    "scheduling_timeout=3600",   # queue wait budget (Create)
    "execution_timeout=3600",    # run budget (Connect)
    "cleanup_timeout=600",       # teardown budget (Delete)
    "builds_dir=/shared/builds", # optional; where per-job build dirs are rooted
  ]
```

See [examples/runner-config.toml](examples/runner-config.toml).

## Build & test

Builds against a **local gitlab-runner checkout** via a `replace` in
[`go.mod`](go.mod) (machine-specific — update it for other checkouts), so it needs
the Runner's Go toolchain. Our `go` directive tracks the Runner's `go.mod`
(currently `go 1.26.11`), so `GOTOOLCHAIN=auto` fetches the right one; when the
Runner branch bumps it, bump ours to match and run `go mod tidy`.

```bash
go build ./...      # build
go vet ./...        # vet
gofmt -l .          # format check
go test ./...       # test
```

The timeout split is proven two ways without any HPC hardware:

- [`internal/executor/executor_integration_test.go`](internal/executor/executor_integration_test.go)
  — drives the `ExecutionStream` directly against a fake `jacamar-auth` bash shim,
  asserting the scheduling and execution timeouts fire independently.
- [`internal/executor/e2e_test.go`](internal/executor/e2e_test.go) — the full wire
  path through the Runner's real gRPC server/client in-process, including the
  `CloseWrite` half-close.

Smoke-test the handshake:

```bash
GITLAB_RUNNER_PLUGIN=GITLAB_RUNNER_PLUGIN_24601 ./jacamar-plugin
```

## Demo: real Slurm, real jacamar

[`deploy/slurm-harness`](deploy/slurm-harness) is a self-contained demo: one
container running single-node Slurm, jacamar, and a harness that drives this
plugin through queue-wait, execution, and teardown, asserting that the two
timeouts fire independently. Everything is built from pinned upstream sources
(jacamar-ci, and the `plugin-executor` branch of MR 6705), so it needs only
Docker:

```bash
docker compose -f deploy/slurm-harness/docker-compose.yml up --build
```

See [deploy/slurm-harness/README.md](deploy/slurm-harness/README.md) for what it
shows and what it found. The same image can also run the MR 6705 GitLab Runner
against a real GitLab instance: see
[deploy/slurm-harness/GITLAB.md](deploy/slurm-harness/GITLAB.md).

## Status

The timeout split is **demonstrated end-to-end against real Slurm and real
jacamar** (jacamar-ci v0.27.1, `--no-auth`) by the demo, and in-process through
the Runner's real gRPC by the tests. The Runner-side Connect changes it depends
on are on the `plugin-executor` branch (MR 6705) and merge with it.

Not yet exercised: jacamar-auth with downscoping, and a full GitLab pipeline
through a Runner built from MR 6705.

Known gaps and the roadmap live in
[docs/architecture.md](docs/architecture.md#known-gaps--roadmap).
