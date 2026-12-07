# Architecture

How the plugin maps GitLab Runner's plugin-executor lifecycle onto Jacamar's
scheduler actions to get independent scheduling and execution timeouts, and the
verified contracts that pin the design.

## The core idea: RPC → Jacamar action → timeout

The whole plugin is this mapping ([internal/executor/executor.go](../internal/executor/executor.go)):

| `ExecutorPlugin` method | Role | Jacamar action (`JACAMAR_SCHEDULER_ACTION`) | Timeout |
|---|---|---|---|
| `Create` | **scheduling phase** — acquire + hold an allocation, return when RUNNING | `allocate` | `scheduling_timeout` |
| `Connect` | **execution phase** — run the streamed script in the allocation | `reattach` | `execution_timeout` |
| `Delete` | **teardown** — release the allocation (+ after_script, off-node) | `cancel` | `cleanup_timeout` |
| `Init` / `SchemaSpec` | validate config | — | — |
| `Discover` / `Reserve` / `Unreserve` / `WorkloadOptions` | stubbed (v1 capacity model) | — | — |

Each phase runs under its own `context.WithTimeout`, so the queue-wait budget and
the run budget are enforced independently — regardless of any single job timeout
the Runner imposes. That independence is the entire reason the plugin exists.

## Why the plugin-executor framework, not the custom-executor stages

MR 6705 is a **provider/fleeting-style** interface, not the custom-executor stage
model. Its lifecycle already separates *provisioning* (`Create`) from *execution*
(`Connect`) from *teardown* (`Delete`) — three distinct gRPC calls. That seam is
exactly what two independent timeouts require: one budget per call.

An earlier version of this repo targeted GitLab's abandoned **step-runner**
interface; that scaffold has been removed. The plugin now **implements the
Runner's `ExecutorPlugin` interface directly**, importing
`gitlab.com/gitlab-org/gitlab-runner/executors/plugin` and reusing its
`Handshake` / `ExecutorGRPCPlugin` / `Credentials` / `Spec` / `WorkloadOptions`
types (the reference pattern is the Runner's own `executors/plugin/stub`).

## Runner-side contract (verified against the gitlab-runner source)

- The Runner builds a **stable per-job `Credentials`**
  (`{JobID, ProjectID, Variables, StatePayload}`) and passes the *same* object to
  `Create`, `Connect`, and `Delete`. So **`JobID` is the session key**, and
  `Variables` is the CI environment. The job token is `Variables["CI_JOB_TOKEN"]`.
- Plugin config arrives in `Init`'s `common.RunnerConfig` at
  `.Plugin.PluginConfig` — a free-form `[]string` ("arguments for the plugin to
  configure itself"). Settings are encoded as `key=value` entries there
  ([internal/config](../internal/config)); there is no structured Jacamar config
  block. `SchemaSpec` returns empty, like the reference stub.
- `Connect` returns an `ExecutionStream` (`io.ReadWriteCloser` + `ExitCode()`);
  the Runner's own gRPC server pumps the stream. The Runner writes the script into
  the stream and half-closes; Jacamar needs a complete script *file*, so
  [`jobconn.go`](../internal/executor/jobconn.go) accumulates the script on `Write`
  and launches `reattach` on **`CloseWrite`**. This needs small Runner-side edits
  — see [runner-connect-contract.md](runner-connect-contract.md).

## Jacamar contract (verified against jacamar-ci `main`)

The subprocess driver ([internal/jacamar](../internal/jacamar)) depends on these:

- **`allocate` is drivable and is the right primitive.** It maps to a bare
  `salloc` allocation with **no script run** — the acquire-and-hold the scheduling
  phase needs. (`detach` would `sbatch` the actual build script, double-running it
  — do *not* use it for `Create`.)
- **Env vars are `CUSTOM_ENV_`-prefixed.** Jacamar reads its user variables via
  `GetUserVars`, which prepends `CUSTOM_ENV_`. The driver must set
  `CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION` / `_JOB_KEY`. Setting the bare names is
  invisible to Jacamar and silently falls through to the default action
  (`sbatch --wait`, which collapses both timeouts). Guarded by
  [`driver_test.go`](../internal/jacamar/driver_test.go).
- **The run stage argv is `run <script_path> <stage>`** (the GitLab
  custom-executor contract). The script is a **file**, not stdin.
- **`run`/`prepare` take no `--configuration` flag.** They load config from the
  **raw** env var `JACAMAR_CI_CONFIG_STR` (read via plain `os.Getenv`, *not*
  `CUSTOM_ENV_`-prefixed), whose value is **base64-encoded TOML**. The plugin
  synthesizes it in `Init` by base64-encoding the config file, rather than running
  the `config` stage (whose own `os.Setenv` would not survive across separate
  subprocesses).
- **Deployment dependency:** Jacamar's `IdentifyAction` honors the admin's
  `[batch]` config — if scheduler actions are disabled, or `allocate`/`reattach`/
  `cancel` aren't in the allowed set, it silently reverts to the default action.
  The Jacamar config **must** permit these three actions.

## Process model

Each phase re-execs `jacamar-auth`; nothing is held in-process between phases
except the plugin's own session state. `jacamar-auth` is launched as a
**process-group leader** (`Setpgid`) with a `Cancel` that sends `SIGKILL` to the
group and a `WaitDelay` bound, so a timeout tears down the whole scheduler process
tree (sbatch/srun/monitors) rather than orphaning HPC-facing processes.

Session state ([internal/session](../internal/session)) is **in-memory**, keyed by
`JobID`: build dir, scheduler job key, variables, and the per-phase budgets. It is
fine while the plugin outlives each job; disk persistence to survive a mid-job
restart is a follow-up (that is what `Discover` would rehydrate).

## Testing

- **Unit / integration** — a fake `jacamar-auth` bash shim branches on
  `CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION` and honors injected timings, so the two
  timeouts can be proven to fire independently with no scheduler
  ([executor_integration_test.go](../internal/executor/executor_integration_test.go)).
- **In-process end-to-end** — the plugin is driven through the Runner's real gRPC
  server/client, exercising the `CloseWrite` half-close on the real wire path
  ([e2e_test.go](../internal/executor/e2e_test.go)).
- **Real Slurm** — [deploy/slurm-harness](../deploy/slurm-harness) runs the plugin
  against real jacamar (v0.27.1, `--no-auth`) and Slurm 24.11 in one container and
  asserts the split live: a queued allocation times out in `Create`, a running job
  times out in `Connect`, and a job runs inside the held allocation.

## Known gaps / roadmap

Deliberate scope boundaries, not oversights:

1. **Runner-side Connect changes** — the file-based script contract needs four
   small edits in `gitlab-runner/executors/plugin`
   ([runner-connect-contract.md](runner-connect-contract.md)). Committed on the
   `plugin-executor` branch (MR 6705) and pushed to `origin/plugin-executor`, and
   validated in-process. No separate PR needed — they merge when 6705 merges.
2. **Raw job payload (MR 6705)** — Jacamar's config stage requires
   `JOB_RESPONSE_FILE` (the server's job payload) and cross-checks it against the
   job's environment to detect tampering. `interface.go` documents
   `Credentials.StatePayload` as that raw payload, but `plugin.go` sends only the
   job token, so the plugin synthesizes the payload from the job's variables —
   which satisfies Jacamar but makes its tamper check compare a value with
   itself. Sending the raw payload as documented would restore it; the plugin
   already passes a JSON `StatePayload` through verbatim.
3. **Scheduling timeouts are retried (MR 6705)** — the plugin's `Create` runs in
   the Runner's `Prepare`, which the Runner retries up to 3 times unless the error
   is a `common.BuildError`. Plugin errors arrive over gRPC as plain errors, so a
   scheduling timeout is retried and a job can queue for up to three scheduling
   budgets. The Runner needs a way for a plugin to mark a failure as final.
4. **Build-dir ownership** — the per-job build dir + script are `0755` so a
   downscoped user can reach the script. That is world-readable: on a multi-tenant
   login node the build dir should be `chown`ed to the resolved target user (which
   Jacamar knows post-downscope; the plugin does not).
5. **id-token / downscope var** — the token reaches Jacamar via `Variables`
   (re-exported `CUSTOM_ENV_*`); Jacamar's configured id-token variable for
   downscoping must be present among the job variables. Confirm the exact variable
   Jacamar's auth flow reads.
6. **In-memory session store** — disk persistence to survive a mid-job plugin
   restart is a follow-up.
7. **after_script** runs off-node per Jacamar's native model; wiring that substage
   into `Delete` is a follow-up.
8. **Auth/downscope re-established per phase** — a long queue wait in `Create`
   risks job-token expiry before `Connect`; id-token refresh is a follow-up.
9. **Jacamar v0.27.1 issues found by the demo (upstream)** — `reattach` discards
   `srun`'s exit status, so a failing script reports success; and
   `slurm_squeue = true` cannot `reattach` (its job-id query is rejected by
   squeue and the error text is parsed as job id 18). Details in
   [deploy/slurm-harness/README.md](../deploy/slurm-harness/README.md).
