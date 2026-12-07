#!/usr/bin/env bash
# DEMO_MODE=gitlab: run the MR 6705 GitLab Runner, with this plugin as its
# executor, against a real GitLab instance. Jobs go Runner -> plugin -> jacamar
# (--no-auth) -> Slurm, all inside this container. entrypoint.sh has already
# started Slurm. See GITLAB.md.
set -euo pipefail

: "${GITLAB_URL:?set GITLAB_URL to your GitLab instance, e.g. https://gitlab.com}"
: "${RUNNER_TOKEN:?set RUNNER_TOKEN to the runner authentication token (glrt-...)}"

home=/home/harness
cfg_dir="${home}/.gitlab-runner"
install -d -o harness -g harness -m 0700 "${cfg_dir}"
# Jobs' builds and cache must be absolute and writable by the job user; the
# plugin keeps its per-job script files apart from them.
install -d -o harness -g harness "${home}/ci/builds" "${home}/ci/cache" "${home}/plugin"

# The config holds the runner token: owner-only.
(
  umask 077
  cat > "${cfg_dir}/config.toml" <<EOF
concurrent = 1
check_interval = 3

[[runners]]
  name = "${RUNNER_NAME:-jacamar-plugin-demo}"
  url = "${GITLAB_URL}"
  token = "${RUNNER_TOKEN}"
  executor = "plugin"
  shell = "bash"
  builds_dir = "${home}/ci/builds"
  cache_dir = "${home}/ci/cache"
  [runners.plugin]
    plugin_path = "/usr/local/bin/jacamar-plugin"
    plugin_config = [
      "jacamar_path=/usr/local/bin/jacamar",
      "no_auth=true",
      "jacamar_config=/etc/jacamar/config.toml",
      "builds_dir=${home}/plugin",
      "scheduling_timeout=${SCHEDULING_TIMEOUT:-3600}",
      "execution_timeout=${EXECUTION_TIMEOUT:-3600}",
      "cleanup_timeout=${CLEANUP_TIMEOUT:-600}",
    ]
EOF
)
chown harness:harness "${cfg_dir}/config.toml"

echo ">> verifying the runner token with ${GITLAB_URL}"
runuser -u harness -- gitlab-runner verify --config "${cfg_dir}/config.toml"

echo ">> running the MR 6705 GitLab Runner: plugin executor -> jacamar -> Slurm"
echo "   scheduling_timeout=${SCHEDULING_TIMEOUT:-3600}s execution_timeout=${EXECUTION_TIMEOUT:-3600}s"
cd "${home}"
exec runuser -u harness -- gitlab-runner run \
  --config "${cfg_dir}/config.toml" --working-directory "${home}"
