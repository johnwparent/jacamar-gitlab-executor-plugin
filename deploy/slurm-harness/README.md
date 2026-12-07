# Demo: independent scheduling and execution timeouts on real Slurm

One container, one command. It runs single-node **Slurm 24.11** and **jacamar-ci
v0.27.1**, and a harness that drives the jacamar plugin executor the way GitLab
Runner's plugin-executor framework ([MR 6705]) does. It shows that a job's
**queue wait** and its **run** are bounded by separate timeouts: an hour in the
queue no longer eats into the time a job has to run.

```bash
docker compose -f deploy/slurm-harness/docker-compose.yml up --build
```

Run it from the repository root. Docker is the only requirement. Everything is
built inside the image from pinned upstream sources, so it builds natively on
`amd64` or `arm64`. The first build takes a few minutes; later runs take about
two. The container exits 0 when every plugin scenario passes.

The same image also runs the MR 6705 GitLab Runner against a **real GitLab
instance**; see [GITLAB.md](GITLAB.md).

## What it shows

Each scenario is a full job lifecycle through the plugin: `Create` (scheduling)
→ `Connect` (execution) → `Delete` (teardown), against jacamar's `allocate`,
`reattach`, and `cancel` scheduler actions.

| Scenario | Setup | Expected |
|---|---|---|
| **scheduling-timeout** | A placeholder job holds the only CPU; scheduling budget 8s, execution budget 300s | The plugin's allocation pends in the queue and `Create` gives up at 8s. Execution never starts. |
| **execution-timeout** | Free node; scheduling budget 300s, execution budget 8s | The allocation starts, the job runs, and it is stopped at 8s of *execution*. The scheduling budget is never touched. |
| **happy-path** | Generous budgets | The job runs inside the held allocation and its output streams back. |
| **exit-code-propagation** | A job that exits 7 | Checks jacamar itself; see [Findings](#findings-in-jacamar-ci-v0271). |

Output from a run on this image:

```
=== scenario: scheduling-timeout ===
    queue blocker job 1 is RUNNING, holding the node for up to 120s
    Create timed out in scheduling phase after 8.0s (budget 8s), never entered execution
--- PASS scheduling-timeout (11.1s)

=== scenario: execution-timeout ===
    allocation reached RUNNING in 5.1s (scheduling budget 300s)
    execution timed out after 8.0s (budget 8s), scheduling budget of 300s was untouched
--- PASS execution-timeout (13.2s)

=== scenario: happy-path ===
    job ran inside the held allocation and streamed its output back:
      hello-from-slurm on slurm-demo in job 4
--- PASS happy-path (40.4s)

=== scenario: exit-code-propagation ===
--- KNOWN ISSUE exit-code-propagation (40.2s): script exited 7 inside the allocation, but jacamar reported exit code 0
    jacamar-ci v0.27.1: internal/executors/slurm/run.go reattachRun discards srun's result ...

3/4 scenarios passed (1 known jacamar issue(s) reproduced, not counted as failures)
```

## Findings in jacamar-ci v0.27.1

Running against real jacamar turned up two upstream issues. Both are reproducible
here.

1. **`reattach` reports success when the job fails.** In
   `internal/executors/slurm/run.go`, `reattachRun` → `submitAndMonitor` receives
   `srun`'s result on `cmdErr` but discards it (`<-cmdErr`) and returns `nil`. In
   the demo, `srun` prints `task 0: Exited with exit code 7` and jacamar still
   exits 0. Any workflow that runs the build through `reattach` reports failing
   jobs as passing. The `exit-code-propagation` scenario checks this, and reports
   PASS once it is fixed.

2. **`slurm_squeue = true` cannot `reattach`.** `constructJobIDCommand` builds
   `squeue … --Format=%.18i`, which mixes `--Format` (field names) with `-o`
   printf syntax. squeue rejects it with
   `Invalid job format specification: %.18i`. `retrieveJobID` then reads that
   error text as output, and `numCharsOnly` extracts **`18`**, so `srun
   --jobid=18` targets a nonexistent job. `--Format=JobID` would fix it. This
   demo therefore uses the default `sacct` path, with `slurmdbd` and MariaDB.

One more behavior to confirm is intended: **`--no-auth` still verifies
`CI_JOB_JWT`**. The config stage fetches `<CI_SERVER_URL>/oauth/discovery/keys`
and checks the token's signature and claims. Under `--no-auth` nothing is
authorized or downscoped, so this may be stricter than needed.

## How the demo stands in for GitLab

There is no GitLab instance. The harness provides the two things jacamar needs
from one, so jacamar's own checks run unmodified:

- **The job's identity token.** The harness serves a JWKS on loopback and signs a
  `CI_JOB_JWT` per job with the claims jacamar validates
  ([`fakegitlab.go`](../../cmd/slurm-harness/fakegitlab.go)). Nothing here is a
  credential for anything real.
- **The job variables a Runner always sets**, such as `CI_JOB_ID`,
  `CI_JOB_TOKEN`, `CI_SERVER_URL`, and `CI_RUNNER_SHORT_TOKEN`, with placeholder
  values.

The plugin itself is what a Runner would load: the harness calls its
`Init`/`Create`/`Connect`/`Delete` directly, exactly as the Runner's gRPC layer
does. The in-process Runner gRPC path is covered separately by
[`e2e_test.go`](../../internal/executor/e2e_test.go).

## What is in the image

| Piece | Source | Pinned by |
|---|---|---|
| jacamar (`--no-auth`) | `gitlab.com/ecp-ci/jacamar-ci` | `JACAMAR_REF` (`v0.27.1`) |
| gitlab-runner `executors/plugin` | `plugin-executor` branch of [MR 6705] | `RUNNER_REF` (commit) |
| GitLab Runner (for [GITLAB.md](GITLAB.md)) | same commit, built as `gitlab-runner` | `RUNNER_REF` |
| jacamar plugin + harness | this repository | — |
| Slurm 24.11, slurmdbd, MariaDB, munge | Debian trixie | base image |

- **Unprivileged.** Slurm runs without cgroups (`CgroupPlugin=disabled`), so the
  container needs no privileges. Slurm 23.11, as shipped by Ubuntu 24.04, cannot
  run without cgroups and needs a writable cgroupfs.
- **One node, one CPU, on purpose.** Occupying the single CPU forces a real queue
  wait instead of a simulated one.
- **Jobs run as the unprivileged `harness` user.** jacamar runs with `--no-auth`,
  so there is no downscoping; that is out of scope for this demo.
- **[`jacamar/config.toml`](jacamar/config.toml)** permits the `allocate`,
  `reattach`, and `cancel` actions the plugin needs, and shortens jacamar's
  polling interval (`command_delay`) to 5s.

## Options

| Variable | Default | Meaning |
|---|---|---|
| `HARNESS_SHORT_TIMEOUT` | `8` | The budget each scenario expects to fire (seconds) |
| `HARNESS_LONG_TIMEOUT` | `300` | The budget each scenario expects not to fire |
| `HARNESS_BLOCK_SECONDS` | `120` | How long the blocker job holds the CPU |
| `HARNESS_ONLY` | all | Comma-separated scenarios to run, e.g. `happy-path` |

For example:

```bash
docker compose -f deploy/slurm-harness/docker-compose.yml run --rm -e HARNESS_ONLY=scheduling-timeout demo
```

To build against another jacamar release or Runner commit:

```bash
docker compose -f deploy/slurm-harness/docker-compose.yml build \
  --build-arg JACAMAR_REF=v0.27.1 --build-arg RUNNER_REF=<commit on plugin-executor>
```

[MR 6705]: https://gitlab.com/gitlab-org/gitlab-runner/-/merge_requests/6705
