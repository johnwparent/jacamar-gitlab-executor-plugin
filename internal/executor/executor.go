// Package executor implements gitlab-runner's ExecutorPlugin interface
// (gitlab-runner MR 6705), fronting the Jacamar HPC custom executor.
//
// It maps the Runner's provider-style lifecycle onto Jacamar's scheduler actions
// to obtain independent scheduling and execution timeouts:
//
//	Create  -> acquire+hold an allocation, wait for RUNNING (scheduling timeout)
//	Connect -> run before_script+script inside the allocation (execution timeout)
//	Delete  -> cancel the allocation + run after_script off-node (teardown)
package executor

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"gitlab.com/gitlab-org/gitlab-runner/common"
	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"

	"jacamar-plugin/internal/config"
	"jacamar-plugin/internal/jacamar"
	"jacamar-plugin/internal/session"
)

// stageBuildScript is the stage name passed as the second run-stage argument to
// jacamar (`run <script> <stage>`).
//
// NOTE: the Runner calls Connect once per build stage (prepare_script,
// get_sources, step/build_script, after_script, ...), but the plugin-executor
// Connect contract conveys only the credentials and the streamed script — NOT
// the stage name (see gitlab-runner executors/plugin/plugin.go Run->Connect). So
// every stage's script is run under this single label. That is functionally fine
// (each script executes in the held allocation via reattach), but it means
// jacamar cannot distinguish the stages. Surfacing the real stage would need a
// Connect wire change — roadmap.
//
// jacamar treats both "build_script" and "step_script" as the batch stage
// (glstages.StepScriptStage, verified against v0.27.1); any other stage name is
// run locally on the login node instead of through the scheduler.
const stageBuildScript = "build_script"

// jobScriptName is the file, inside the per-job build dir, that holds the script
// jacamar-auth executes for the run stage.
const jobScriptName = "job.sh"

// placeholderScript stands in for the job script on the allocate and cancel
// actions, which submit no script. It must still be bash: jacamar rejects any
// batch-stage script whose first line does not name bash.
const placeholderScript = "#!/usr/bin/env bash\n# allocate/cancel: jacamar submits no script for these actions.\n"

// Build dir and job script are widened from MkdirTemp's default 0700 so the
// downscoped target user (which jacamar-auth switches to) can traverse the dir
// and read/execute the script we hand the run stage. On a multi-tenant login
// node this is world-readable; a shared builds_dir with per-user ownership (or a
// chown to the target user) is the hardening path.
const (
	buildDirPerm  os.FileMode = 0o755
	jobScriptPerm os.FileMode = 0o755
)

// Executor carries plugin-wide state established at Init and shared across the
// per-job Create/Connect/Delete calls.
type Executor struct {
	cfg      *config.JacamarConfig
	driver   *jacamar.Driver
	sessions *session.Store

	// mu guards conns and the lazy initialization of each session's shared
	// execution deadline.
	mu    sync.Mutex
	conns map[string]*jobConn
}

// Compile-time assertion that we satisfy the Runner's plugin contract.
var _ runnerplugin.ExecutorPlugin = (*Executor)(nil)

func New() *Executor {
	return &Executor{sessions: session.NewStore(), conns: make(map[string]*jobConn)}
}

// SchemaSpec advertises the plugin's config/workload option shapes. The Runner
// unmarshals these into a common.RunnerConfig / WorkloadOptions (example/default
// objects, not JSON-Schema); the reference stub returns none and our config
// arrives via plugin_config, so we return nil.
func (e *Executor) SchemaSpec(_ context.Context) (*common.RunnerConfig, runnerplugin.WorkloadOptions, error) {
	return nil, nil, nil
}

// Init validates the plugin configuration carried in the RunnerConfig's plugin
// block and prepares the jacamar-auth driver.
func (e *Executor) Init(_ context.Context, _ *slog.Logger, cfg common.RunnerConfig) error {
	if cfg.Plugin == nil {
		return fmt.Errorf("missing [runners.plugin] configuration")
	}
	jc, err := config.New(cfg.Plugin.PluginConfig)
	if err != nil {
		return err
	}
	if err := jc.Validate(); err != nil {
		return fmt.Errorf("invalid jacamar plugin config: %w", err)
	}
	e.cfg = jc

	// Jacamar's run/prepare stages take no --configuration flag; they read the
	// config from JACAMAR_CI_CONFIG_STR (base64 TOML). Each job's config stage
	// supplies the properly scoped value in its job state (see Create); this
	// encoding of the whole file is only a fallback for a stage run without it.
	tomlBytes, err := os.ReadFile(jc.JacamarConfig)
	if err != nil {
		return fmt.Errorf("read jacamar config %q: %w", jc.JacamarConfig, err)
	}
	configState := base64.StdEncoding.EncodeToString(tomlBytes)

	e.driver = jacamar.New(jc.JacamarAuthPath, jc.JacamarConfig, configState, jc.NoAuth)
	return nil
}

// Discover reconnects to work after a restart. v1 stub: nothing to rediscover
// (the in-memory session store does not survive a restart yet).
func (e *Executor) Discover(_ context.Context, _ uint64, _ bool, _ func(runnerplugin.Credentials, uint64) error) error {
	return nil
}

// WorkloadOptions seeds the per-job options the Runner hands back to Create.
// v1 exposes the per-phase timeouts from config; per-job overrides parsed from
// the Spec are a follow-up.
func (e *Executor) WorkloadOptions(_ context.Context, _ runnerplugin.Spec) (runnerplugin.WorkloadOptions, error) {
	return runnerplugin.WorkloadOptions{
		"scheduling_timeout": e.cfg.SchedulingTimeout,
		"execution_timeout":  e.cfg.ExecutionTimeout,
	}, nil
}

// Reserve/Unreserve manage a capacity slot. v1 stub: mint an opaque token with
// no real accounting.
func (e *Executor) Reserve(_ context.Context) (string, error) {
	return randomToken(), nil
}

func (e *Executor) Unreserve(_ context.Context, _ string) error {
	return nil
}

// Create is the SCHEDULING phase. It walks jacamar's custom-executor lifecycle up
// to a held allocation — config (job state), prepare, then the allocate action,
// which blocks only until the allocation is RUNNING — all bounded by the
// scheduling timeout. Provisioning output is streamed to w. On success the job
// session is recorded for Connect.
func (e *Executor) Create(ctx context.Context, creds runnerplugin.Credentials, _ string, w io.Writer, options runnerplugin.WorkloadOptions) error {
	if creds.JobID == "" {
		return fmt.Errorf("credentials missing job id")
	}

	buildDir, err := os.MkdirTemp(e.cfg.BuildsDir, "jacamar-"+sanitize(creds.JobID)+"-")
	if err != nil {
		return fmt.Errorf("create build dir: %w", err)
	}
	if err := os.Chmod(buildDir, buildDirPerm); err != nil {
		_ = os.RemoveAll(buildDir)
		return fmt.Errorf("chmod build dir: %w", err)
	}

	sess := &session.Session{
		JobID:             creds.JobID,
		SchedulerJobKey:   "cijob" + sanitize(creds.JobID), // alphanumeric, per-job (not pipeline-shared)
		BuildDir:          buildDir,
		Variables:         creds.Variables,
		SchedulingTimeout: optInt(options, "scheduling_timeout", e.cfg.SchedulingTimeout),
		ExecutionTimeout:  optInt(options, "execution_timeout", e.cfg.ExecutionTimeout),
		CleanupTimeout:    e.cfg.CleanupTimeout,
	}

	if sess.JobResponseFile, err = writeJobResponse(buildDir, creds); err != nil {
		_ = os.RemoveAll(buildDir)
		return err
	}

	schedCtx, cancel := deadlineContext(ctx, sess.SchedulingTimeout)
	defer cancel()

	// fail tears down what a failed pre-allocation stage left behind. On a
	// scheduling timeout the teardown runs asynchronously, so a slow cleanup
	// cannot extend Create past the budget it just exceeded.
	fail := func(stage string, code int, err error) error {
		if schedCtx.Err() == context.DeadlineExceeded {
			go e.teardown(sess, false)
			return fmt.Errorf("scheduling timed out during %s after %ds", stage, sess.SchedulingTimeout)
		}
		e.teardown(sess, false)
		if err != nil {
			return fmt.Errorf("%s stage: %w", stage, err)
		}
		return fmt.Errorf("%s stage exited with code %d", stage, code)
	}

	// config stage (custom-executor config_exec): jacamar resolves the job's
	// directories and emits the stateful environment that prepare and run
	// refuse to start without.
	state, code, err := e.configStage(schedCtx, sess, w)
	if err != nil || code != 0 {
		return fail("config", code, err)
	}
	sess.StateEnv = state

	// prepare stage (custom-executor prepare_exec): let jacamar set up the job
	// environment before we acquire the allocation.
	if code, err := e.driver.Run(schedCtx, jacamar.Phase{
		Args:   []string{"prepare"},
		Vars:   sess.Variables,
		State:  sess.RawEnv(),
		Output: w,
	}); err != nil || code != 0 {
		return fail("prepare", code, err)
	}

	// allocate ignores the script contents (bare salloc), but the run stage still
	// requires a script path argument; write a placeholder the target user can
	// read. jacamar only accepts Runner-generated bash scripts for the batch stage
	// (augmenter: line 1 must name bash), so the placeholder is one too.
	scriptPath := filepath.Join(buildDir, jobScriptName)
	if err := os.WriteFile(scriptPath, []byte(placeholderScript), jobScriptPerm); err != nil {
		e.teardown(sess, false)
		return fmt.Errorf("write job script: %w", err)
	}
	_ = os.Chmod(scriptPath, jobScriptPerm) // ensure perms despite umask

	code, err = e.driver.Run(schedCtx, jacamar.Phase{
		Args:   []string{"run", scriptPath, stageBuildScript},
		Action: jacamar.ActionAllocate,
		JobKey: sess.SchedulerJobKey,
		Vars:   sess.Variables,
		State:  sess.RawEnv(),
		Output: w,
	})
	if err != nil || code != 0 {
		if schedCtx.Err() == context.DeadlineExceeded {
			// Release the (possibly granted) allocation asynchronously: a slow
			// `cancel` must not extend Create past the scheduling budget it just
			// exceeded. sess is not stored on this path, so this goroutine owns
			// its teardown.
			go e.teardown(sess, true)
			return fmt.Errorf("scheduling timed out after %ds waiting for allocation to start running", sess.SchedulingTimeout)
		}
		// salloc may have been granted before the failure (e.g. jacamar's wait
		// for RUNNING gave up), so release best-effort.
		e.teardown(sess, true)
		if err != nil {
			return fmt.Errorf("acquiring allocation: %w", err)
		}
		return fmt.Errorf("allocation acquisition exited with code %d", code)
	}

	e.sessions.Put(sess)
	return nil
}

// configStage runs jacamar's config stage and returns the job_env state from
// its JSON payload, which jacamar prints on stdout.
func (e *Executor) configStage(ctx context.Context, sess *session.Session, w io.Writer) (map[string]string, int, error) {
	var stdout bytes.Buffer
	code, err := e.driver.Run(ctx, jacamar.Phase{
		Args:   []string{"config", "--configuration", e.driver.ConfigPath()},
		Vars:   sess.Variables,
		State:  sess.RawEnv(),
		Output: w,
		Stdout: &stdout,
	})
	if err != nil || code != 0 {
		_, _ = w.Write(stdout.Bytes()) // errors may be reported on stdout too
		return nil, code, err
	}
	state, err := parseConfigState(stdout.Bytes())
	if err != nil {
		_, _ = w.Write(stdout.Bytes())
		return nil, 0, err
	}
	return state, 0, nil
}

// parseConfigState extracts job_env from the config stage's stdout. jacamar
// prints its payload as a single JSON object; the last such line wins and any
// other output is ignored.
func parseConfigState(out []byte) (map[string]string, error) {
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var payload struct {
			JobEnv map[string]string `json:"job_env"`
		}
		if err := json.Unmarshal([]byte(line), &payload); err != nil {
			continue
		}
		if len(payload.JobEnv) == 0 {
			return nil, errors.New("config payload has no job_env state")
		}
		return payload.JobEnv, nil
	}
	return nil, errors.New("config stage printed no JSON payload")
}

// Connect is the EXECUTION phase: it returns an ExecutionStream that runs the
// streamed job script inside the held allocation, bounded by the execution
// timeout, independent of the scheduling wait already spent in Create.
func (e *Executor) Connect(ctx context.Context, creds runnerplugin.Credentials) (runnerplugin.ExecutionStream, error) {
	sess, ok := e.sessions.Get(creds.JobID)
	if !ok {
		return nil, fmt.Errorf("no active allocation for job %s", creds.JobID)
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	// One execution budget for the whole job. The Runner calls Connect once per
	// build stage, so start the execution clock on the first stage and share the
	// resulting deadline across all of them — otherwise each stage would get a
	// fresh execution_timeout and the single budget would be multiplied by the
	// number of stages. A timeout of 0 means no execution deadline.
	var execDeadline time.Time
	if sess.ExecutionTimeout > 0 {
		if sess.ExecutionDeadline.IsZero() {
			sess.ExecutionDeadline = time.Now().Add(time.Duration(sess.ExecutionTimeout) * time.Second)
		}
		execDeadline = sess.ExecutionDeadline
	}

	conn, err := newJobConn(ctx, e.driver, sess, execDeadline)
	if err != nil {
		return nil, err
	}
	e.conns[creds.JobID] = conn
	return conn, nil
}

// Delete is the TEARDOWN phase: stop any execution still in flight, then release
// the allocation and the job's directories (see teardown) and drop the session.
// after_script runs off-node per Jacamar's native model; wiring that substage is
// a follow-up.
func (e *Executor) Delete(_ context.Context, creds runnerplugin.Credentials) error {
	sess, ok := e.sessions.Get(creds.JobID)
	if !ok {
		return nil // nothing to tear down
	}

	// Stop and WAIT for any in-flight execution before tearing down, so we never
	// cancel the allocation or delete the script file out from under a
	// still-running reattach. conn.Close cancels the exec context and blocks until
	// the jacamar process has actually exited.
	e.mu.Lock()
	conn := e.conns[creds.JobID]
	delete(e.conns, creds.JobID)
	e.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}

	e.teardown(sess, true)
	e.sessions.Delete(creds.JobID)
	return nil
}

// teardown releases what a job holds, best effort and bounded by one cleanup
// timeout: the allocation (cancelAlloc, once one may exist), jacamar's own job
// directories via its cleanup stage (once config has produced job state), and
// our build dir. Errors are swallowed: teardown must not block job completion,
// and the scheduler reclaims orphaned allocations.
func (e *Executor) teardown(sess *session.Session, cancelAlloc bool) {
	ctx, cancel := deadlineContext(context.Background(), sess.CleanupTimeout)
	defer cancel()

	if cancelAlloc {
		_, _ = e.driver.Run(ctx, jacamar.Phase{
			Args:   []string{"run", filepath.Join(sess.BuildDir, jobScriptName), stageBuildScript},
			Action: jacamar.ActionCancel,
			JobKey: sess.SchedulerJobKey,
			Vars:   sess.Variables,
			State:  sess.RawEnv(),
			Output: io.Discard,
		})
	}
	if sess.StateEnv != nil {
		// cleanup stage (custom-executor cleanup_exec): removes jacamar's
		// per-job script directory, which the allocate/reattach/cancel actions
		// share and so must outlive every one of them.
		_, _ = e.driver.Run(ctx, jacamar.Phase{
			Args:   []string{"cleanup", "--configuration", e.driver.ConfigPath()},
			Vars:   sess.Variables,
			State:  sess.RawEnv(),
			Output: io.Discard,
		})
	}
	if sess.BuildDir != "" {
		_ = os.RemoveAll(sess.BuildDir)
	}
}

// deadlineContext derives a per-phase context from parent. A timeout <= 0 means
// "no plugin-imposed deadline" — the phase is then bounded only by the parent
// context and the scheduler's own limits. (A literal context.WithTimeout(ctx, 0)
// would otherwise be born already expired and fail the phase instantly.)
func deadlineContext(parent context.Context, timeoutSeconds int) (context.Context, context.CancelFunc) {
	if timeoutSeconds <= 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, time.Duration(timeoutSeconds)*time.Second)
}

// optInt reads an integer-valued option from a WorkloadOptions map, tolerating
// the float64 that JSON round-tripping produces. Falls back to def.
func optInt(opts runnerplugin.WorkloadOptions, key string, def int) int {
	v, ok := opts[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	default:
		return def
	}
}

// sanitize reduces s to characters safe for an alphanumeric-validated scheduler
// job key and for filesystem path segments.
func sanitize(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			out = append(out, r)
		}
	}
	return string(out)
}

func randomToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
