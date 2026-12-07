# syntax=docker/dockerfile:1
#
# Self-contained demo of the jacamar-plugin's independent scheduling and
# execution timeouts, against real Slurm and real jacamar. Everything is built
# from pinned upstream sources, so it builds natively on any architecture with
# no local checkouts:
#
#   docker compose -f deploy/slurm-harness/docker-compose.yml up --build
#
# Build context is the repository root (see docker-compose.yml).

ARG GO_IMAGE=golang:1.26-bookworm

# ---------------------------------------------------------------------------
# jacamar, from the pinned jacamar-ci release.
FROM ${GO_IMAGE} AS jacamar
ARG JACAMAR_REPO=https://gitlab.com/ecp-ci/jacamar-ci.git
ARG JACAMAR_REF=v0.27.1
ENV GOTOOLCHAIN=auto
RUN git clone --quiet --depth 1 --branch "${JACAMAR_REF}" "${JACAMAR_REPO}" /src/jacamar
WORKDIR /src/jacamar
# Same flags as jacamar's own build-jacamar target. Only `jacamar` is needed: the
# demo drives `jacamar --no-auth` (no GitLab to verify job tokens).
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -tags netgo,osusergo,getent -o /out/jacamar ./cmd/jacamar

# ---------------------------------------------------------------------------
# gitlab-runner at the pinned plugin-executor commit (MR 6705): the plugin imports
# its executors/plugin package, and the real-GitLab mode runs it as the Runner.
FROM ${GO_IMAGE} AS runner
ARG RUNNER_REPO=https://gitlab.com/gitlab-community/gitlab-org/gitlab-runner.git
ARG RUNNER_REF=b625666ba6cfecdcb390c47cc8973971bd4a678f
RUN git init --quiet /src/gitlab-runner \
 && git -C /src/gitlab-runner fetch --quiet --depth 1 "${RUNNER_REPO}" "${RUNNER_REF}" \
 && git -C /src/gitlab-runner checkout --quiet FETCH_HEAD

# ---------------------------------------------------------------------------
# The MR 6705 Runner itself, for the real-GitLab mode (see GITLAB.md).
FROM ${GO_IMAGE} AS runner-bin
ENV GOTOOLCHAIN=auto CGO_ENABLED=0
COPY --from=runner /src/gitlab-runner /src/gitlab-runner
WORKDIR /src/gitlab-runner
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/gitlab-runner .

# ---------------------------------------------------------------------------
# The plugin and the demo harness (which has the plugin compiled in).
FROM ${GO_IMAGE} AS plugin
ENV GOTOOLCHAIN=auto CGO_ENABLED=0
COPY --from=runner /src/gitlab-runner /src/gitlab-runner
WORKDIR /src/plugin
COPY go.mod go.sum ./
COPY main.go ./
COPY cmd ./cmd
COPY internal ./internal
# go.mod's replace points at a developer checkout; aim it at the pinned runner
# and reconcile module versions with that commit.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go mod edit -replace gitlab.com/gitlab-org/gitlab-runner=/src/gitlab-runner \
 && go mod tidy \
 && go build -trimpath -o /out/jacamar-plugin . \
 && go build -trimpath -o /out/slurm-harness ./cmd/slurm-harness

# ---------------------------------------------------------------------------
# Runtime: single-node Slurm + jacamar + the harness + the MR 6705 Runner.
# git is for real jobs' get_sources stage. No Go toolchain.
# Debian trixie ships Slurm 24.11, which can run without cgroups
# (CgroupPlugin=disabled), so the container needs no privileges. (Slurm 23.11,
# e.g. Ubuntu 24.04, insists on a writable cgroupfs and systemd/dbus.)
FROM debian:trixie
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      slurm-wlm slurmdbd mariadb-server munge ca-certificates tini \
      git git-lfs \
 && rm -rf /var/lib/apt/lists/*

# Unprivileged user the jobs run as (jacamar --no-auth runs as its caller).
RUN useradd --create-home --shell /bin/bash harness

COPY deploy/slurm-harness/slurm/slurm.conf.in /etc/slurm/slurm.conf.in
COPY deploy/slurm-harness/slurm/cgroup.conf /etc/slurm/cgroup.conf
COPY --chown=slurm:slurm --chmod=0600 deploy/slurm-harness/slurm/slurmdbd.conf /etc/slurm/slurmdbd.conf
COPY deploy/slurm-harness/jacamar/config.toml /etc/jacamar/config.toml
COPY --from=jacamar /out/jacamar /usr/local/bin/jacamar
COPY --from=plugin /out/jacamar-plugin /out/slurm-harness /usr/local/bin/
# Jobs' generated scripts call `gitlab-runner` from PATH (artifacts, cache).
COPY --from=runner-bin /out/gitlab-runner /usr/local/bin/gitlab-runner
COPY deploy/slurm-harness/entrypoint.sh deploy/slurm-harness/gitlab-mode.sh /usr/local/bin/

# tini reaps the Slurm daemons the entrypoint backgrounds.
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["/usr/local/bin/entrypoint.sh"]
