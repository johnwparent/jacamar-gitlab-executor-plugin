package executor_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitlab.com/gitlab-org/gitlab-runner/common"
	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"

	"jacamar-plugin/internal/executor"
)

// fakeAuthShim simulates jacamar-auth using the real env/argv contract: the
// scheduler action arrives as CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION, and the run
// stage is invoked as `run <script_path> <stage>`. Per-job timings are passed as
// CUSTOM_ENV_SHIM_* variables so a test can make the queue-wait (allocate) or the
// execution (reattach) exceed its budget.
const fakeAuthShim = `#!/usr/bin/env bash
# Like jacamar --no-auth, accept a leading --no-auth.
if [ "$1" = "--no-auth" ]; then shift; fi
if [ "$1" = "config" ]; then
  # config_exec: requires --configuration, prints the JSON payload (job_env).
  if [ "$2" != "--configuration" ] || [ -z "$3" ]; then
    echo "config: missing --configuration" >&2; exit 2
  fi
  if [ ! -s "${JOB_RESPONSE_FILE:-}" ]; then
    echo "config: no JOB_RESPONSE_FILE" >&2; exit 2
  fi
  if [ -n "${CUSTOM_ENV_SHIM_CONFIG_EXIT:-}" ]; then
    echo "config failed" >&2; exit "${CUSTOM_ENV_SHIM_CONFIG_EXIT}"
  fi
  echo '{"builds_dir":"/tmp/b","job_env":{"JACAMAR_CI_BASE_DIR":"/tmp/base","JACAMAR_CI_CONFIG_STR":"c2NvcGVk"}}'
  exit 0
fi
# Every later stage needs the config stage's state, as real jacamar does.
if [ "${JACAMAR_CI_BASE_DIR:-}" != "/tmp/base" ] || [ "${JACAMAR_CI_CONFIG_STR:-}" != "c2NvcGVk" ]; then
  echo "$1: missing config-stage state" >&2; exit 3
fi
if [ "$1" = "cleanup" ]; then
  if [ -n "${CUSTOM_ENV_SHIM_CLEANUP_MARKER:-}" ]; then
    : > "${CUSTOM_ENV_SHIM_CLEANUP_MARKER}"
  fi
  exit 0
fi
if [ "$1" = "prepare" ]; then
  echo "prepare ok"
  exit "${CUSTOM_ENV_SHIM_PREPARE_EXIT:-0}"
fi
action="${CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION}"
script_path="$2"
case "$action" in
  allocate)
    echo "queued ${CUSTOM_ENV_JACAMAR_SCHEDULER_JOB_KEY} (stage=$3)"
    sleep "${CUSTOM_ENV_SHIM_PEND_SECONDS:-0}"
    echo "RUNNING"
    exit 0
    ;;
  reattach)
    echo "exec: $(cat "${script_path}")"
    if [ -n "${CUSTOM_ENV_SHIM_SPAM:-}" ]; then
      # Keep producing output until killed, like a chatty build.
      while :; do echo "spam spam spam spam spam spam spam spam spam spam spam"; done
    fi
    sleep "${CUSTOM_ENV_SHIM_RUN_SECONDS:-0}"
    exit "${CUSTOM_ENV_SHIM_EXIT_CODE:-0}"
    ;;
  cancel)
    if [ -n "${CUSTOM_ENV_SHIM_CANCEL_MARKER:-}" ]; then
      : > "${CUSTOM_ENV_SHIM_CANCEL_MARKER}"
    fi
    echo "cancelled ${CUSTOM_ENV_JACAMAR_SCHEDULER_JOB_KEY}"
    exit 0
    ;;
  *)
    echo "unexpected action '${action}'" >&2
    exit 2
    ;;
esac
`

func newExecutor(t *testing.T) *executor.Executor {
	t.Helper()
	dir := t.TempDir()

	shim := filepath.Join(dir, "jacamar-auth")
	if err := os.WriteFile(shim, []byte(fakeAuthShim), 0o755); err != nil {
		t.Fatal(err)
	}
	conf := filepath.Join(dir, "jacamar.toml")
	if err := os.WriteFile(conf, []byte("# dummy\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var cfg common.RunnerConfig
	cfg.Plugin = &common.PluginConfig{
		PluginConfig: []string{
			"jacamar_auth_path=" + shim,
			"jacamar_config=" + conf,
			"scheduling_timeout=3600",
			"execution_timeout=3600",
		},
	}

	e := executor.New()
	if err := e.Init(context.Background(), nil, cfg); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return e
}

func creds(jobID string, vars map[string]string) runnerplugin.Credentials {
	return runnerplugin.Credentials{JobID: jobID, Variables: vars}
}

// runJob drives an ExecutionStream the way the Runner does: write the script,
// half-close (CloseWrite), drain output to EOF, then read the exit code.
func runJob(t *testing.T, conn runnerplugin.ExecutionStream, script string) (string, int) {
	t.Helper()
	if _, err := io.WriteString(conn, script); err != nil {
		t.Fatalf("write script: %v", err)
	}
	cw, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("ExecutionStream does not support CloseWrite")
	}
	if err := cw.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	out, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	code := conn.ExitCode()
	_ = conn.Close()
	return string(out), code
}

// TestSchedulingTimeoutFiresIndependently: a long queue wait trips Create's
// scheduling timeout, and Connect is never reached.
func TestSchedulingTimeoutFiresIndependently(t *testing.T) {
	e := newExecutor(t)
	var out strings.Builder

	err := e.Create(context.Background(),
		creds("1", map[string]string{"SHIM_PEND_SECONDS": "3"}),
		"",
		&out,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 1, "execution_timeout": 30})

	if err == nil {
		t.Fatal("expected scheduling timeout, got nil")
	}
	if !strings.Contains(err.Error(), "scheduling timed out") {
		t.Fatalf("expected scheduling-timeout error, got: %v", err)
	}
}

// TestExecutionTimeoutFiresIndependently: a generous scheduling budget lets the
// allocation start immediately, but a long-running job trips Connect's separate
// execution timeout — proving the two budgets are decoupled.
func TestExecutionTimeoutFiresIndependently(t *testing.T) {
	e := newExecutor(t)
	c := creds("2", map[string]string{"SHIM_PEND_SECONDS": "0", "SHIM_RUN_SECONDS": "3"})

	var createOut strings.Builder
	if err := e.Create(context.Background(), c, "", &createOut,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 1}); err != nil {
		t.Fatalf("Create should succeed (fast allocation): %v", err)
	}

	conn, err := e.Connect(context.Background(), c)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	out, code := runJob(t, conn, "echo hello")
	if code == 0 {
		t.Fatal("expected non-zero exit from execution timeout")
	}
	if !strings.Contains(out, "execution timed out") {
		t.Fatalf("expected execution-timeout notice in output, got: %q", out)
	}
}

// TestHappyPath: fast allocation + fast job returns the job's exit code and
// streams its output, with both budgets generous.
func TestHappyPath(t *testing.T) {
	e := newExecutor(t)
	c := creds("3", map[string]string{"SHIM_EXIT_CODE": "7"})

	var createOut strings.Builder
	if err := e.Create(context.Background(), c, "", &createOut,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 30}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !strings.Contains(createOut.String(), "RUNNING") {
		t.Fatalf("expected allocation output to reach RUNNING, got: %q", createOut.String())
	}

	conn, err := e.Connect(context.Background(), c)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	out, code := runJob(t, conn, "echo hello")
	if code != 7 {
		t.Fatalf("expected exit code 7, got %d", code)
	}
	if !strings.Contains(out, "exec: echo hello") {
		t.Fatalf("expected job output streamed, got: %q", out)
	}

	if err := e.Delete(context.Background(), c); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// Session is gone: a second Connect finds no allocation.
	if _, err := e.Connect(context.Background(), c); err == nil {
		t.Fatal("expected error connecting after Delete")
	}
}

// TestExecutionBudgetSharedAcrossStages: the Runner calls Connect once per build
// stage, so the single execution_timeout must be shared across stages, not reset
// per stage. Stage 1 consumes the whole budget; stage 2 must then fail fast
// against the already-expired shared deadline rather than getting a fresh budget.
func TestExecutionBudgetSharedAcrossStages(t *testing.T) {
	e := newExecutor(t)
	c := creds("55", map[string]string{"SHIM_PEND_SECONDS": "0", "SHIM_RUN_SECONDS": "5"})

	var createOut strings.Builder
	if err := e.Create(context.Background(), c, "", &createOut,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 2}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Stage 1 runs 5s against a 2s budget -> times out, consuming the budget.
	conn1, err := e.Connect(context.Background(), c)
	if err != nil {
		t.Fatalf("Connect 1: %v", err)
	}
	_, code1 := runJob(t, conn1, "stage one")
	if code1 != 124 {
		t.Fatalf("stage 1 expected execution-timeout exit 124, got %d", code1)
	}

	// Stage 2 shares the now-expired deadline: it must return almost immediately,
	// NOT run for another fresh 2s. (With the per-stage bug it would take ~2s.)
	conn2, err := e.Connect(context.Background(), c)
	if err != nil {
		t.Fatalf("Connect 2: %v", err)
	}
	start := time.Now()
	_, code2 := runJob(t, conn2, "stage two")
	elapsed := time.Since(start)
	if code2 != 124 {
		t.Fatalf("stage 2 expected shared-deadline timeout (124), got %d", code2)
	}
	if elapsed > time.Second {
		t.Fatalf("stage 2 took %v; execution budget was not shared (got a fresh per-stage timeout)", elapsed)
	}
}

// TestZeroTimeoutDisablesDeadline: a timeout of 0 means "no plugin-imposed
// deadline" and must not fail the phase instantly (a literal WithTimeout(0) would).
func TestZeroTimeoutDisablesDeadline(t *testing.T) {
	e := newExecutor(t)
	c := creds("66", map[string]string{"SHIM_PEND_SECONDS": "0", "SHIM_RUN_SECONDS": "0"})

	var createOut strings.Builder
	if err := e.Create(context.Background(), c, "", &createOut,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 0, "execution_timeout": 0}); err != nil {
		t.Fatalf("Create with scheduling_timeout=0 should not instantly time out: %v", err)
	}

	conn, err := e.Connect(context.Background(), c)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, code := runJob(t, conn, "echo hi")
	if code != 0 {
		t.Fatalf("execution_timeout=0 should run to completion, got exit %d", code)
	}
}

// returnsWithin reports whether f returns within d. On false, f is left running.
func returnsWithin(d time.Duration, f func()) bool {
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// TestCloseWithoutReaderReturns: when the Runner cancels a job, the server's
// output pump stops reading our stream at its first failed Send. Close must still
// tear the job down and return, rather than wait for a worker that is blocked
// writing output nobody will read. Delete must then complete too.
func TestCloseWithoutReaderReturns(t *testing.T) {
	e := newExecutor(t)
	c := creds("45", map[string]string{"SHIM_RUN_SECONDS": "60"})
	if err := e.Create(context.Background(), c, "", io.Discard,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 60}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	conn, err := e.Connect(context.Background(), c)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if _, err := io.WriteString(conn, "echo hi"); err != nil {
		t.Fatalf("write script: %v", err)
	}
	if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	// Let the job start and emit output that is never read.
	time.Sleep(300 * time.Millisecond)

	if !returnsWithin(10*time.Second, func() { _ = conn.Close() }) {
		t.Fatal("Close hung waiting for a job whose output nobody reads")
	}
	if !returnsWithin(10*time.Second, func() { _ = e.Delete(context.Background(), c) }) {
		t.Fatal("Delete hung after Close")
	}
}

// TestConfigFailureFailsCreate: the config stage runs first; if it fails, Create
// fails before prepare or any allocation.
func TestConfigFailureFailsCreate(t *testing.T) {
	e := newExecutor(t)
	c := creds("89", map[string]string{"SHIM_CONFIG_EXIT": "4"})
	err := e.Create(context.Background(), c, "", io.Discard,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 30})
	if err == nil || !strings.Contains(err.Error(), "config stage") {
		t.Fatalf("expected config-stage failure, got: %v", err)
	}
}

// TestDeleteRunsCleanupStage: teardown runs jacamar's cleanup stage with the job
// state, so jacamar's per-job script directory does not outlive the job.
func TestDeleteRunsCleanupStage(t *testing.T) {
	e := newExecutor(t)
	marker := filepath.Join(t.TempDir(), "cleaned")
	c := creds("90", map[string]string{"SHIM_CLEANUP_MARKER": marker})
	if err := e.Create(context.Background(), c, "", io.Discard,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 30}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := e.Delete(context.Background(), c); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("Delete did not run the cleanup stage with job state: %v", err)
	}
}

// TestPrepareFailureFailsCreate: a non-zero prepare stage aborts Create before
// any allocation is acquired.
func TestPrepareFailureFailsCreate(t *testing.T) {
	e := newExecutor(t)
	c := creds("88", map[string]string{"SHIM_PREPARE_EXIT": "3"})
	var out strings.Builder
	err := e.Create(context.Background(), c, "", &out,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 30})
	if err == nil || !strings.Contains(err.Error(), "prepare stage") {
		t.Fatalf("expected prepare-stage failure, got: %v", err)
	}
}

// TestBuildDirAndScriptAccessible: the per-job build dir and script are readable/
// traversable by non-owners, so the downscoped target user can reach the script.
func TestBuildDirAndScriptAccessible(t *testing.T) {
	dir := t.TempDir()
	shim := filepath.Join(dir, "jacamar-auth")
	if err := os.WriteFile(shim, []byte(fakeAuthShim), 0o755); err != nil {
		t.Fatal(err)
	}
	conf := filepath.Join(dir, "jacamar.toml")
	if err := os.WriteFile(conf, []byte("# dummy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	builds := filepath.Join(dir, "builds")
	if err := os.Mkdir(builds, 0o755); err != nil {
		t.Fatal(err)
	}

	var cfg common.RunnerConfig
	cfg.Plugin = &common.PluginConfig{PluginConfig: []string{
		"jacamar_auth_path=" + shim,
		"jacamar_config=" + conf,
		"builds_dir=" + builds,
	}}
	e := executor.New()
	if err := e.Init(context.Background(), nil, cfg); err != nil {
		t.Fatalf("Init: %v", err)
	}

	var out strings.Builder
	if err := e.Create(context.Background(), creds("77", nil), "", &out,
		runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 30}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	entries, _ := os.ReadDir(builds)
	var jobDir string
	for _, en := range entries {
		if en.IsDir() && strings.HasPrefix(en.Name(), "jacamar-") {
			jobDir = filepath.Join(builds, en.Name())
		}
	}
	if jobDir == "" {
		t.Fatal("no per-job build dir created under builds_dir")
	}
	di, err := os.Stat(jobDir)
	if err != nil {
		t.Fatal(err)
	}
	if di.Mode().Perm()&0o055 == 0 {
		t.Errorf("build dir not traversable/readable by non-owner: %v", di.Mode().Perm())
	}
	si, err := os.Stat(filepath.Join(jobDir, "job.sh"))
	if err != nil {
		t.Fatalf("stat job.sh: %v", err)
	}
	if si.Mode().Perm()&0o055 == 0 {
		t.Errorf("job script not readable/executable by non-owner: %v", si.Mode().Perm())
	}
}

// guard against pathological hangs in CI
func TestMain(m *testing.M) {
	done := make(chan int, 1)
	go func() { done <- m.Run() }()
	select {
	case code := <-done:
		os.Exit(code)
	case <-time.After(60 * time.Second):
		os.Stderr.WriteString("executor integration tests timed out\n")
		os.Exit(1)
	}
}
