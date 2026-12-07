// Command slurm-harness drives the jacamar-plugin against a REAL jacamar-auth and
// a REAL batch scheduler (Slurm) to prove the plugin's central claim: that the
// scheduling (queue-wait) timeout and the execution (run) timeout fire
// independently.
//
// It exercises the plugin's Go API directly (Init/Create/Connect/Delete) exactly
// as the amended gitlab-runner would over gRPC — see internal/executor/e2e_test.go
// for the in-process gRPC equivalent that uses a fake jacamar-auth shim. This
// harness is the "Layer A" test from the design: plugin <-> jacamar <-> Slurm,
// with NO GitLab and NO downscoping in the loop.
//
// It runs three scenarios and exits non-zero if any assertion fails:
//
//  1. scheduling-timeout: occupy the (single-CPU) node so the plugin's allocate
//     PENDs in queue, with a short scheduling budget and a generous execution
//     budget. Create must fail with a scheduling timeout WITHOUT ever entering
//     the execution phase.
//  2. execution-timeout: leave the node free so allocate reaches RUNNING quickly
//     (generous scheduling budget), then run a script that sleeps past a short
//     execution budget. Connect must report an execution timeout (exit 124).
//  3. happy-path: generous budgets, a trivial script; assert the real exit code
//     and streamed output come back.
//
// Configuration is via environment variables (see envConfig). The scheduler CLI
// (sbatch/squeue/scancel) must be on PATH for the queue-occupancy step.
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"gitlab.com/gitlab-org/gitlab-runner/common"
	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"

	"jacamar-plugin/internal/executor"
)

type envConfig struct {
	authPath  string // JACAMAR_PATH (or JACAMAR_AUTH_PATH): the jacamar binary
	noAuth    bool   // JACAMAR_NO_AUTH: drive `jacamar --no-auth` (no GitLab needed)
	confPath  string // JACAMAR_CONFIG: path to jacamar config TOML
	buildsDir string // HARNESS_BUILDS_DIR: root for per-job build dirs (optional)
	partition string // SLURM_PARTITION: partition to submit into (default "debug")

	// Timeout budgets (seconds) chosen so each scenario isolates one timeout.
	// Kept generous enough to tolerate real scheduler latency.
	shortTimeout int // HARNESS_SHORT_TIMEOUT: the budget expected to fire (default 8)
	longTimeout  int // HARNESS_LONG_TIMEOUT: the budget expected NOT to fire (default 300)
	blockSeconds int // HARNESS_BLOCK_SECONDS: how long the queue-blocker holds the node (default 120)
}

func loadEnv() (envConfig, error) {
	c := envConfig{
		authPath:     envOr("JACAMAR_PATH", os.Getenv("JACAMAR_AUTH_PATH")),
		noAuth:       os.Getenv("JACAMAR_NO_AUTH") == "true",
		confPath:     os.Getenv("JACAMAR_CONFIG"),
		buildsDir:    os.Getenv("HARNESS_BUILDS_DIR"),
		partition:    envOr("SLURM_PARTITION", "debug"),
		shortTimeout: envIntOr("HARNESS_SHORT_TIMEOUT", 8),
		longTimeout:  envIntOr("HARNESS_LONG_TIMEOUT", 300),
		blockSeconds: envIntOr("HARNESS_BLOCK_SECONDS", 120),
	}
	if c.authPath == "" || c.confPath == "" {
		return c, fmt.Errorf("JACAMAR_PATH and JACAMAR_CONFIG must be set")
	}
	return c, nil
}

func main() {
	cfg, err := loadEnv()
	if err != nil {
		fatal("config: %v", err)
	}
	if gitlab, err = startFakeGitLab(); err != nil {
		fatal("job identity: %v", err)
	}

	scenarios := []struct {
		name string
		run  func(envConfig) error
		// knownIssue, when set, marks a check of jacamar behavior (not of the
		// plugin) that is known to fail in the pinned jacamar release. A failure
		// is reported as a reproduced known issue rather than a demo failure, and
		// a pass means the issue appears fixed.
		knownIssue string
	}{
		{name: "scheduling-timeout", run: runSchedulingTimeout},
		{name: "execution-timeout", run: runExecutionTimeout},
		{name: "happy-path", run: runHappyPath},
		{name: "exit-code-propagation", run: runExitCodePropagation, knownIssue: "jacamar-ci v0.27.1: " +
			"internal/executors/slurm/run.go reattachRun discards srun's result (submitAndMonitor " +
			"reads cmdErr and drops it, then returns nil), so a failing script under the " +
			"reattach action is reported as success"},
	}

	// HARNESS_ONLY optionally restricts the run to a comma-separated list of
	// scenario names, e.g. HARNESS_ONLY=happy-path.
	only := map[string]bool{}
	for _, name := range strings.Split(os.Getenv("HARNESS_ONLY"), ",") {
		if name = strings.TrimSpace(name); name != "" {
			only[name] = true
		}
	}

	var failed, ran, known int
	for _, s := range scenarios {
		if len(only) > 0 && !only[s.name] {
			continue
		}
		ran++
		fmt.Printf("\n=== scenario: %s ===\n", s.name)
		start := time.Now()
		err := s.run(cfg)
		switch {
		case err != nil && s.knownIssue != "":
			fmt.Printf("--- KNOWN ISSUE %s (%.1fs): %v\n    %s\n", s.name, time.Since(start).Seconds(), err, s.knownIssue)
			known++
		case err != nil:
			fmt.Printf("--- FAIL %s (%.1fs): %v\n", s.name, time.Since(start).Seconds(), err)
			failed++
		case s.knownIssue != "":
			fmt.Printf("--- PASS %s (%.1fs): the known jacamar issue appears fixed\n", s.name, time.Since(start).Seconds())
		default:
			fmt.Printf("--- PASS %s (%.1fs)\n", s.name, time.Since(start).Seconds())
		}
	}

	fmt.Printf("\n%d/%d scenarios passed", ran-failed-known, ran)
	if known > 0 {
		fmt.Printf(" (%d known jacamar issue(s) reproduced, not counted as failures)", known)
	}
	fmt.Println()
	if failed > 0 {
		os.Exit(1)
	}
}

// runSchedulingTimeout proves the scheduling timeout fires in Create, on its own,
// while the job is stuck in the queue — and that the execution phase is never
// reached.
func runSchedulingTimeout(cfg envConfig) error {
	// Occupy the single-CPU node so the plugin's allocate cannot start.
	blocker, err := occupyNode(cfg)
	if err != nil {
		return fmt.Errorf("occupy node: %w", err)
	}
	defer blocker.release()

	// Short scheduling budget (should fire); long execution budget (irrelevant).
	exec, err := newExecutor(cfg, cfg.shortTimeout, cfg.longTimeout)
	if err != nil {
		return err
	}
	creds := jobCreds("1001")

	var out bytes.Buffer
	start := time.Now()
	err = exec.Create(context.Background(), creds, "res", &out, nil)
	elapsed := time.Since(start)
	_ = exec.Delete(context.Background(), creds) // best-effort; session not stored on failure

	if err == nil {
		return fmt.Errorf("Create unexpectedly succeeded while the node was occupied\noutput:\n%s", out.String())
	}
	if !strings.Contains(strings.ToLower(err.Error()), "scheduling timed out") {
		return fmt.Errorf("Create failed but not with a scheduling timeout: %v\noutput:\n%s", err, out.String())
	}
	if !durationNear(elapsed, cfg.shortTimeout) {
		return fmt.Errorf("scheduling timeout fired at %.1fs, expected ~%ds (budget did not bound the wait)", elapsed.Seconds(), cfg.shortTimeout)
	}
	fmt.Printf("    Create timed out in scheduling phase after %.1fs (budget %ds), never entered execution\n", elapsed.Seconds(), cfg.shortTimeout)
	return nil
}

// runExecutionTimeout proves the execution timeout fires in Connect, on its own,
// after scheduling has already succeeded within a generous scheduling budget.
func runExecutionTimeout(cfg envConfig) error {
	// Generous scheduling budget (allocate should reach RUNNING quickly on the
	// now-free node); short execution budget (should fire).
	exec, err := newExecutor(cfg, cfg.longTimeout, cfg.shortTimeout)
	if err != nil {
		return err
	}
	creds := jobCreds("1002")
	defer exec.Delete(context.Background(), creds)

	var createOut bytes.Buffer
	schedStart := time.Now()
	if err := exec.Create(context.Background(), creds, "res", &createOut, nil); err != nil {
		return fmt.Errorf("Create (expected to succeed) failed: %v\noutput:\n%s", err, createOut.String())
	}
	fmt.Printf("    allocation reached RUNNING in %.1fs (scheduling budget %ds)\n", time.Since(schedStart).Seconds(), cfg.longTimeout)

	// Run a script that sleeps well past the short execution budget.
	script := fmt.Sprintf("echo starting; sleep %d; echo should-not-reach\n", cfg.shortTimeout*10)
	runStart := time.Now()
	out, code, err := runScript(exec, creds, script)
	elapsed := time.Since(runStart)
	if err != nil {
		return fmt.Errorf("Connect/exec: %w", err)
	}

	if code != 124 {
		return fmt.Errorf("expected execution-timeout exit code 124, got %d\noutput:\n%s", code, out)
	}
	if !strings.Contains(out, "execution timed out") {
		return fmt.Errorf("expected 'execution timed out' in output, got:\n%s", out)
	}
	if strings.Contains(out, "should-not-reach") {
		return fmt.Errorf("script ran to completion; execution timeout did not interrupt it\noutput:\n%s", out)
	}
	if !durationNear(elapsed, cfg.shortTimeout) {
		return fmt.Errorf("execution timeout fired at %.1fs, expected ~%ds", elapsed.Seconds(), cfg.shortTimeout)
	}
	fmt.Printf("    execution timed out after %.1fs (budget %ds), scheduling budget of %ds was untouched\n", elapsed.Seconds(), cfg.shortTimeout, cfg.longTimeout)
	return nil
}

// runHappyPath proves that, with generous budgets, a real job runs to completion
// with its exit code and output streamed back.
func runHappyPath(cfg envConfig) error {
	exec, err := newExecutor(cfg, cfg.longTimeout, cfg.longTimeout)
	if err != nil {
		return err
	}
	creds := jobCreds("1003")
	defer exec.Delete(context.Background(), creds)

	var createOut bytes.Buffer
	if err := exec.Create(context.Background(), creds, "res", &createOut, nil); err != nil {
		return fmt.Errorf("Create failed: %v\noutput:\n%s", err, createOut.String())
	}

	out, code, err := runScript(exec, creds, "echo hello-from-slurm on $(hostname) in job $SLURM_JOB_ID\n")
	if err != nil {
		return fmt.Errorf("Connect/exec: %w", err)
	}
	if code != 0 {
		return fmt.Errorf("expected exit code 0, got %d\noutput:\n%s", code, out)
	}
	if !strings.Contains(out, "hello-from-slurm") || !strings.Contains(out, "in job ") || strings.Contains(out, "in job \n") {
		return fmt.Errorf("expected job stdout from inside the allocation streamed back, got:\n%s", out)
	}
	fmt.Printf("    job ran inside the held allocation and streamed its output back:\n")
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.Contains(line, "hello-from-slurm") {
			fmt.Printf("      %s\n", strings.TrimSpace(line))
		}
	}
	return nil
}

// runExitCodePropagation checks that a failing script's exit code reaches the
// Runner. The plugin relays whatever exit code jacamar returns (unit-tested
// against the shim); this checks what jacamar itself returns under reattach.
func runExitCodePropagation(cfg envConfig) error {
	exec, err := newExecutor(cfg, cfg.longTimeout, cfg.longTimeout)
	if err != nil {
		return err
	}
	creds := jobCreds("1004")
	defer exec.Delete(context.Background(), creds)

	var createOut bytes.Buffer
	if err := exec.Create(context.Background(), creds, "res", &createOut, nil); err != nil {
		return fmt.Errorf("Create failed: %v\noutput:\n%s", err, createOut.String())
	}

	out, code, err := runScript(exec, creds, "echo about-to-fail\nexit 7\n")
	if err != nil {
		return fmt.Errorf("Connect/exec: %w", err)
	}
	if code != 7 {
		return fmt.Errorf("script exited 7 inside the allocation, but jacamar reported exit code %d", code)
	}
	fmt.Printf("    script's exit code 7 reached the Runner\n")
	_ = out
	return nil
}

// newExecutor builds and Init's a plugin instance with the given per-phase
// timeout budgets (seconds).
func newExecutor(cfg envConfig, schedulingTimeout, executionTimeout int) (*executor.Executor, error) {
	e := executor.New()
	pluginConfig := []string{
		"jacamar_auth_path=" + cfg.authPath,
		"jacamar_config=" + cfg.confPath,
		fmt.Sprintf("scheduling_timeout=%d", schedulingTimeout),
		fmt.Sprintf("execution_timeout=%d", executionTimeout),
	}
	if cfg.buildsDir != "" {
		pluginConfig = append(pluginConfig, "builds_dir="+cfg.buildsDir)
	}
	if cfg.noAuth {
		pluginConfig = append(pluginConfig, "no_auth=true")
	}
	var rc common.RunnerConfig
	rc.Plugin = &common.PluginConfig{PluginConfig: pluginConfig}
	if err := e.Init(context.Background(), nil, rc); err != nil {
		return nil, fmt.Errorf("Init: %w", err)
	}
	return e, nil
}

// runScript drives the execution phase the way the amended Runner does: open the
// stream, write the script, half-close (CloseWrite), then read all output and the
// exit code. The script is sent as bash, as the Runner generates it (jacamar
// rejects batch-stage scripts that are not).
func runScript(e *executor.Executor, creds runnerplugin.Credentials, script string) (string, int, error) {
	conn, err := e.Connect(context.Background(), creds)
	if err != nil {
		return "", 0, fmt.Errorf("Connect: %w", err)
	}
	go func() {
		_, _ = io.WriteString(conn, "#!/usr/bin/env bash\n"+script)
		if cw, ok := conn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()
	out, err := io.ReadAll(conn)
	if err != nil {
		return string(out), 0, fmt.Errorf("read output: %w", err)
	}
	return string(out), conn.ExitCode(), nil
}

// gitlab plays GitLab's job-identity role for the demo (see fakegitlab.go).
var gitlab *fakeGitLab

// jobCreds builds the per-job Credentials the Runner would hand us: the job id
// (numeric, as jacamar requires) and the CI variables a real Runner always sets
// that jacamar requires (envparser.RequiredEnv), including the CI_JOB_JWT
// id_token it verifies against CI_SERVER_URL's JWKS. The driver re-exports them
// CUSTOM_ENV_-prefixed.
func jobCreds(id string) runnerplugin.Credentials {
	token, err := gitlab.jobToken(id)
	if err != nil {
		fatal("job token: %v", err)
	}
	return runnerplugin.Credentials{
		JobID: id,
		Variables: map[string]string{
			"CI_JOB_ID":                id,
			"CI_JOB_JWT":               token,
			"CI_JOB_TOKEN":             "demo-not-a-real-token",
			"CI_CONCURRENT_PROJECT_ID": "0",
			"CI_RUNNER_SHORT_TOKEN":    "demo1234",
			"CI_SERVER_URL":            gitlab.URL,
			"CI_PROJECT_PATH":          "demo/timeout-split",
			"CI_PIPELINE_ID":           "1",
			"CI_JOB_TIMEOUT":           "3600",
		},
	}
}

// blocker is a submitted Slurm job that holds the node so the plugin's allocate
// pends behind it.
type blocker struct{ jobID string }

// occupyNode submits a placeholder job that holds the (single-CPU) node for
// cfg.blockSeconds, and waits until it is actually RUNNING so the subsequent
// plugin allocate is guaranteed to queue behind it (removing the grab-the-node
// race).
func occupyNode(cfg envConfig) (*blocker, error) {
	cmd := exec.Command("sbatch",
		"--parsable",
		"--partition="+cfg.partition,
		"--nodes=1",
		"--ntasks=1",
		"--job-name=harness-blocker",
		// The submitting shell's cwd may not be writable by the job's user, and
		// sbatch's default slurm-<id>.out lands there; the blocker's output is
		// irrelevant anyway.
		"--output=/dev/null",
		"--chdir=/tmp",
		"--wrap=sleep "+itoa(cfg.blockSeconds),
	)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("sbatch blocker: %w (%s)", err, strings.TrimSpace(errb.String()))
	}
	// --parsable prints "<jobid>" or "<jobid>;<cluster>".
	jobID := strings.TrimSpace(out.String())
	if i := strings.IndexByte(jobID, ';'); i >= 0 {
		jobID = jobID[:i]
	}
	if jobID == "" {
		return nil, fmt.Errorf("sbatch returned no job id (out=%q err=%q)", out.String(), errb.String())
	}
	b := &blocker{jobID: jobID}

	// Wait for the blocker to reach RUNNING so the node is genuinely occupied.
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		st := jobState(jobID)
		if st == "R" {
			fmt.Printf("    queue blocker job %s is RUNNING, holding the node for up to %ds\n", jobID, cfg.blockSeconds)
			return b, nil
		}
		if st == "" || st == "F" || st == "CA" || st == "CD" {
			return nil, fmt.Errorf("blocker job %s did not run (state %q)", jobID, st)
		}
		time.Sleep(time.Second)
	}
	b.release()
	return nil, fmt.Errorf("blocker job %s never reached RUNNING within 60s", jobID)
}

func (b *blocker) release() {
	if b == nil || b.jobID == "" {
		return
	}
	_ = exec.Command("scancel", b.jobID).Run()
}

// jobState returns the two-letter Slurm state code for a job id ("R", "PD", ...),
// or "" if squeue no longer lists it.
func jobState(jobID string) string {
	out, err := exec.Command("squeue", "-h", "-j", jobID, "-o", "%t").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// durationNear reports whether d is within a tolerance band around the expected
// budget: never shorter than (budget - 2s), never longer than (budget + 30s), to
// absorb real scheduler/subprocess latency while still catching a budget that
// failed to bound the phase.
func durationNear(d time.Duration, budgetSeconds int) bool {
	lo := time.Duration(budgetSeconds-2) * time.Second
	hi := time.Duration(budgetSeconds+30) * time.Second
	return d >= lo && d <= hi
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIntOr(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n := 0
	if _, err := fmt.Sscanf(v, "%d", &n); err != nil {
		return def
	}
	return n
}

func itoa(n int) string { return fmt.Sprintf("%d", n) }

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "slurm-harness: "+format+"\n", args...)
	os.Exit(2)
}
