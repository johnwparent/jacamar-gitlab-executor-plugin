#!/usr/bin/env bash
# Boot single-node Slurm inside this container, wait for the node, then either
# run the timeout-split harness (DEMO_MODE=harness, the default) or the MR 6705
# GitLab Runner against a real GitLab instance (DEMO_MODE=gitlab, see GITLAB.md).
# Both run as the unprivileged `harness` user.
set -euo pipefail

host="$(hostname -s)"
sed "s/@HOST@/${host}/g" /etc/slurm/slurm.conf.in > /etc/slurm/slurm.conf

echo ">> starting munge"
if [ ! -s /etc/munge/munge.key ]; then
  mungekey --create --keyfile=/etc/munge/munge.key
fi
chown munge:munge /etc/munge/munge.key
chmod 0400 /etc/munge/munge.key
mkdir -p /run/munge
chown munge:munge /run/munge
runuser -u munge -- /usr/sbin/munged --force

mkdir -p /var/spool/slurm/ctld /var/spool/slurm/d /var/log/slurm /run/slurm
chown -R slurm:slurm /var/spool/slurm/ctld /var/log/slurm /run/slurm

echo ">> starting accounting (mariadb + slurmdbd)"
mkdir -p /run/mysqld
chown mysql:mysql /run/mysqld
mariadbd-safe --user=mysql > /var/log/mariadb.log 2>&1 &
for _ in $(seq 1 60); do mariadb-admin ping >/dev/null 2>&1 && break; sleep 1; done
# slurmdbd connects as the `slurm` OS user via the Unix socket: no password.
mariadb -e "CREATE DATABASE IF NOT EXISTS slurm_acct_db;
  CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED VIA unix_socket;
  GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';"
/usr/sbin/slurmdbd
for _ in $(seq 1 30); do sacctmgr -n show cluster >/dev/null 2>&1 && break; sleep 1; done
sacctmgr -i add cluster demo >/dev/null 2>&1 || true

echo ">> starting slurmctld + slurmd on ${host}"
/usr/sbin/slurmctld
/usr/sbin/slurmd

echo ">> waiting for the compute node"
for _ in $(seq 1 60); do
  state="$(sinfo -h -n "${host}" -o '%t' 2>/dev/null || true)"
  case "${state}" in
    idle*|mix*|alloc*) break ;;
    down*|drain*) scontrol update nodename="${host}" state=resume 2>/dev/null || true ;;
  esac
  sleep 1
done
sinfo

# The demo's own (tiny) builds_dir root, and jacamar's data_dir, owned by the
# user the jobs run as.
install -d -o harness -g harness /home/harness/builds /home/harness/jacamar

if [ "${DEMO_MODE:-harness}" = "gitlab" ]; then
  exec /usr/local/bin/gitlab-mode.sh
fi

echo ">> running the timeout-split demo"
cd /home/harness
exec runuser -u harness -- env \
  JACAMAR_PATH=/usr/local/bin/jacamar \
  JACAMAR_NO_AUTH=true \
  JACAMAR_CONFIG=/etc/jacamar/config.toml \
  HARNESS_BUILDS_DIR=/home/harness/builds \
  SLURM_PARTITION="${SLURM_PARTITION:-debug}" \
  HARNESS_SHORT_TIMEOUT="${HARNESS_SHORT_TIMEOUT:-8}" \
  HARNESS_LONG_TIMEOUT="${HARNESS_LONG_TIMEOUT:-300}" \
  HARNESS_BLOCK_SECONDS="${HARNESS_BLOCK_SECONDS:-120}" \
  HARNESS_ONLY="${HARNESS_ONLY:-}" \
  /usr/local/bin/slurm-harness
