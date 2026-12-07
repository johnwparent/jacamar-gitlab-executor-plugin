# Demo against a real GitLab instance

The [timeout demo](README.md) drives the plugin directly, with a stand-in for
GitLab. This guide runs the real thing: a **GitLab Runner built from MR 6705**
picks up jobs from your GitLab instance and runs them through the plugin,
jacamar, and Slurm. Everything stays inside one container:

```
GitLab ──job──> gitlab-runner (MR 6705) ──gRPC──> jacamar plugin ──> jacamar --no-auth ──> Slurm
```

> **Status:** the image builds, the Runner starts, loads the plugin and
> completes the plugin handshake, then polls GitLab for jobs. A job from a real
> GitLab instance has **not yet been run end to end**. Expect rough edges,
> especially in the stages the timeout demo does not exercise: fetching sources,
> artifacts, cache. See [What to expect](#what-to-expect).

## Getting the MR 6705 Runner

The "patched Runner" is the `plugin-executor` branch behind
[MR 6705](https://gitlab.com/gitlab-org/gitlab-runner/-/merge_requests/6705),
in the `gitlab-community` fork. There is no extra patch on top of it.

- **In this image (simplest).** The Dockerfile builds `gitlab-runner` from that
  branch at the commit pinned by `RUNNER_REF`. Nothing else to install.

- **Copy the binaries out**, e.g. to try them on a real login node. All three
  are static Linux binaries for the architecture the image was built on:

  ```bash
  id=$(docker create jacamar-plugin-demo)
  docker cp "$id":/usr/local/bin/gitlab-runner .
  docker cp "$id":/usr/local/bin/jacamar-plugin .
  docker cp "$id":/usr/local/bin/jacamar .
  docker rm "$id"
  ```

- **Build from source.** Needs Go; `GOTOOLCHAIN=auto` fetches the version the
  branch requires:

  ```bash
  git clone --branch plugin-executor https://gitlab.com/gitlab-community/gitlab-org/gitlab-runner.git
  (cd gitlab-runner && go build -o gitlab-runner .)
  # The plugin builds against that checkout:
  cd gitlab-jacamar-plugin
  go mod edit -replace gitlab.com/gitlab-org/gitlab-runner=../gitlab-runner
  go mod tidy && go build -o jacamar-plugin .
  ```

## One-time setup

1. **Use a throwaway project.** Jobs from it run arbitrary code inside the
   container.

2. **Create a project runner.** In GitLab, go to the project's **Settings → CI/CD
   → Runners → New project runner**, give it the tag `jacamar-plugin`, and copy
   the runner authentication token (`glrt-…`).

3. **Raise the project's job timeout.** It is under **Settings → CI/CD → General
   pipelines → Timeout**. GitLab's own job timeout spans the whole job, queue
   wait included, so it must be at least the scheduling plus execution budgets
   you want to allow. The plugin's two budgets work *within* it, not above it.

4. **Give the container the URL and token.** Put them in
   `deploy/slurm-harness/.env`, which is git-ignored:

   ```bash
   GITLAB_URL=https://gitlab.com
   RUNNER_TOKEN=glrt-xxxxxxxxxxxxxxxxxxxx
   ```

5. **Add a pipeline.** Copy [`gitlab/example.gitlab-ci.yml`](gitlab/example.gitlab-ci.yml)
   into the project as `.gitlab-ci.yml`, and set `aud` under `id_tokens` to your
   GitLab URL. Every job needs that `id_tokens: CI_JOB_JWT` block: jacamar
   verifies the token against the instance's signing keys before it runs
   anything, even with `--no-auth`.

## Run it

```bash
docker compose -f deploy/slurm-harness/docker-compose.yml --profile gitlab up --build runner
```

The container boots Slurm, writes the Runner's `config.toml`, and starts
`gitlab-runner run`. The runner should show as online in the project's runner
list. If it keeps logging `Checking for jobs... failed`, the URL or token is
wrong; the startup `verify` step reports problems but does not stop the
container.

Stop it with Ctrl-C. Delete the runner in GitLab when you are done.

## Things to try

**A job in an allocation.** Run `hello-slurm`. The job log shows the plugin's
scheduling phase (jacamar's `Scheduler action: allocate`, then
`Allocation completed`), then the job's stages. The script prints the Slurm job
ID it runs in.

**Queue wait hitting the scheduling budget.**

1. Restart the runner with a short scheduling budget:

   ```bash
   SCHEDULING_TIMEOUT=60 docker compose -f deploy/slurm-harness/docker-compose.yml --profile gitlab up runner
   ```

2. From another terminal, fill the node's only CPU so new allocations queue:

   ```bash
   docker compose -f deploy/slurm-harness/docker-compose.yml exec runner \
     runuser -u harness -- sbatch --wrap "sleep 900" --output=/dev/null --chdir=/tmp
   ```

3. Run `hello-slurm`. After 60s of queueing the job fails with
   `scheduling timed out`, without ever having started. Note that the Runner
   retries a failed preparation up to 3 times, so expect three 60s waits before
   the job fails (see below).

4. Free the node again:

   ```bash
   docker compose -f deploy/slurm-harness/docker-compose.yml exec runner scancel --name=wrap
   ```

**A long job hitting the execution budget.** Restart with
`EXECUTION_TIMEOUT=60` and run the manual `long-running` job. It is stopped
after 60s of *running*, however long it waited in the queue, and the log ends
with `jacamar-plugin: execution timed out after 60s`.

Both budgets are set for the whole runner (`plugin_config`), not per job.

## What to expect

These are known limitations of the pinned jacamar-ci v0.27.1, of MR 6705 at the
pinned commit, and of the demo setup:

- **Failing scripts can show as passed.** jacamar's `reattach` drops the job's
  exit status ([details](README.md#findings-in-jacamar-ci-v0271)), so `exit 1`
  in a script still ends green. Timeouts do fail the job, because the plugin
  reports those itself.
- **A scheduling timeout is retried.** The Runner retries a failed `Prepare`,
  where the plugin's scheduling phase runs, up to 3 times. The plugin cannot
  mark the failure as final across the plugin interface today.
- **Every stage runs inside the allocation.** That includes fetching sources,
  restoring the cache, after_script, and uploading artifacts. The plugin
  interface does not say which stage a script is for, so each stage goes to the
  compute node and needs network access there. Each stage also adds a few
  seconds of jacamar overhead.
- **No downscoping.** jacamar runs with `--no-auth`, so every job runs as the
  container's `harness` user. With a real GitLab, real job tokens make
  jacamar-auth and downscoping possible. That is a natural next step, but it is
  not set up here.
- **Self-managed GitLab with a private CA** needs the CA in the image, plus
  `tls-ca-file` for the Runner and `tls_ca_file` in jacamar's `[general]`. This
  is not wired up.
- **The job payload is reconstructed.** jacamar's job payload file
  (`JOB_RESPONSE_FILE`) is rebuilt from the job's variables, because the plugin
  interface does not pass the server's payload. That is fine for a demo, but
  weakens jacamar's tamper check.
