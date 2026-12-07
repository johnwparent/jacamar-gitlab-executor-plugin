// Package jacamar drives the jacamar-auth binary as a subprocess, reproducing
// the GitLab custom-executor environment contract that jacamar-auth expects.
//
// Because we ARE the executor now (rather than being invoked by the Runner's
// custom executor), we must synthesize that contract ourselves: job variables
// re-exported with the CUSTOM_ENV_ prefix, the CI job token, and the
// JACAMAR_SCHEDULER_ACTION / JACAMAR_SCHEDULER_JOB_KEY that select and key the
// scheduler action.
package jacamar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// Scheduler actions (JACAMAR_SCHEDULER_ACTION values) used to split queue-wait
// from execution.
//
//   - ActionAllocate: acquire and hold a batch allocation, returning once it is
//     RUNNING. This is the scheduling phase (Create).
//   - ActionReattach: run a script inside the held allocation. Execution phase
//     (Connect).
//   - ActionCancel:   release the allocation. Teardown (Delete).
//
// All three are accepted from JACAMAR_SCHEDULER_ACTION by jacamar-ci (verified
// against v0.27.1: actions.StringToType), provided the admin's [batch] config
// permits them (disable_scheduler_actions unset; allowed_actions empty or listing
// them).
const (
	ActionAllocate = "allocate"
	ActionReattach = "reattach"
	ActionCancel   = "cancel"
)

// Driver runs jacamar stages.
type Driver struct {
	authPath    string
	configPath  string
	configState string
	// leadArgs precede every stage's argv, e.g. ["--no-auth"] when driving the
	// plain `jacamar` binary instead of `jacamar-auth`.
	leadArgs []string
}

// New builds a Driver. configState is the base64-encoded jacamar config TOML,
// used as JACAMAR_CI_CONFIG_STR only until a job's config stage has produced the
// properly scoped state (see Phase.State); pass "" if unavailable. With noAuth,
// the binary is the plain `jacamar` application run as `jacamar --no-auth …`:
// the same executor and scheduler-action logic, minus authorization/downscoping.
func New(authPath, configPath, configState string, noAuth bool) *Driver {
	d := &Driver{authPath: authPath, configPath: configPath, configState: configState}
	if noAuth {
		d.leadArgs = []string{"--no-auth"}
	}
	return d
}

// AuthPath returns the configured jacamar binary path.
func (d *Driver) AuthPath() string { return d.authPath }

// ConfigPath returns the jacamar configuration file, which the config and
// cleanup stages take via --configuration.
func (d *Driver) ConfigPath() string { return d.configPath }

// Environment keys jacamar reads via envparser.GetUserVars, which looks them up
// under the CUSTOM_ENV_ prefix (envkeys.UserEnvPrefix). We ARE the executor, so
// we must set the prefixed forms ourselves — setting the bare names is invisible
// to jacamar and silently falls through to DefaultAction (sbatch --wait), which
// would defeat the split-timeout design.
const (
	userEnvPrefix      = "CUSTOM_ENV_"
	keySchedulerAction = "JACAMAR_SCHEDULER_ACTION"
	keySchedulerJobKey = "JACAMAR_SCHEDULER_JOB_KEY"
	// keyConfigState is read by jacamar's run/prepare stages via a RAW os.Getenv
	// (NOT CUSTOM_ENV_-prefixed); its value is base64-encoded TOML.
	keyConfigState = "JACAMAR_CI_CONFIG_STR"
	// statefulPrefix marks jacamar's stateful job variables (envkeys
	// StatefulEnvPrefix), produced by the config stage and read RAW by later
	// stages.
	statefulPrefix = "JACAMAR_CI_"
)

// Phase is a single jacamar-auth invocation.
type Phase struct {
	// Args is the argv passed after the binary. For the run stage this follows
	// the GitLab custom-executor contract: ["run", <script_path>, <stage_name>].
	Args []string
	// Action is the scheduler action (empty for none), exported as
	// CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION.
	Action string
	// JobKey identifies the allocation, exported as
	// CUSTOM_ENV_JACAMAR_SCHEDULER_JOB_KEY. Must be alphanumeric (jacamar
	// validates it).
	JobKey string
	// Vars are the CI job variables (including CI_JOB_TOKEN and any id tokens),
	// re-exported CUSTOM_ENV_-prefixed — this is how jacamar-auth receives the
	// token it needs for downscoping.
	Vars map[string]string
	// State is the job's stateful environment (the config stage's job_env:
	// JACAMAR_CI_* variables, including the scoped JACAMAR_CI_CONFIG_STR),
	// exported RAW. The custom executor would have the Runner inject these into
	// every later stage; we are the executor, so we carry them ourselves.
	State map[string]string
	// Output receives stderr, and stdout too unless Stdout is set.
	Output io.Writer
	// Stdout, when set, receives stdout separately (e.g. to capture the config
	// stage's JSON payload).
	Stdout io.Writer
}

// Run executes one jacamar phase under ctx. It returns the process exit code and
// an error. If ctx's deadline fires, the process is killed and the returned error
// wraps context.DeadlineExceeded (check ctx.Err()).
func (d *Driver) Run(ctx context.Context, p Phase) (exitCode int, err error) {
	args := append(append([]string{}, d.leadArgs...), p.Args...)
	cmd := exec.CommandContext(ctx, d.authPath, args...)
	cmd.Env = d.buildEnv(p)
	cmd.Stdout = p.Output
	if p.Stdout != nil {
		cmd.Stdout = p.Stdout
	}
	cmd.Stderr = p.Output

	// Run jacamar-auth as its own process-group leader so that on a timeout we
	// can kill the whole tree (sbatch/srun/monitor children included) rather
	// than orphaning HPC-facing processes. WaitDelay bounds how long Wait
	// lingers for inherited pipes after the kill, keeping timeouts prompt even
	// if a grandchild still holds the output pipe.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 5 * time.Second

	if err := cmd.Start(); err != nil {
		return -1, fmt.Errorf("start jacamar-auth %v: %w", p.Args, err)
	}

	waitErr := cmd.Wait()

	// A deadline/cancel takes precedence: CommandContext kills the process and
	// surfaces a generic exit error, but ctx.Err() is the real cause.
	if ctx.Err() != nil {
		return -1, fmt.Errorf("jacamar-auth %v: %w", p.Args, ctx.Err())
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			return exitErr.ExitCode(), nil
		}
		return -1, fmt.Errorf("jacamar-auth %v: %w", p.Args, waitErr)
	}
	return 0, nil
}

func (d *Driver) buildEnv(p Phase) []string {
	// Inherit the plugin's own environment (jacamar needs PATH etc. to find
	// sbatch/srun), but strip any CUSTOM_ENV_* already present: jacamar's
	// GetUserVars would read those as spurious job variables, and a stray
	// CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION in particular could override the action
	// we set (e.g. reaching the prepare stage, which sets none). Also drop any
	// inherited JACAMAR_CI_* state: jacamar keys stage behavior off it (e.g.
	// cleanup checks JACAMAR_CI_BASE_DIR), so only this job's state may be seen;
	// likewise JOB_RESPONSE_FILE, which must be this job's payload.
	base := os.Environ()
	env := make([]string, 0, len(base)+len(p.Vars)+len(p.State)+3)
	for _, e := range base {
		if strings.HasPrefix(e, userEnvPrefix) || strings.HasPrefix(e, statefulPrefix) ||
			strings.HasPrefix(e, "JOB_RESPONSE_FILE=") {
			continue
		}
		env = append(env, e)
	}
	add := func(key, val string) {
		env = append(env, userEnvPrefix+key+"="+val)
	}
	for k, v := range p.Vars {
		add(k, v)
	}
	if p.Action != "" {
		add(keySchedulerAction, p.Action)
	}
	if p.JobKey != "" {
		add(keySchedulerJobKey, p.JobKey)
	}
	// Stateful variables are read RAW (no CUSTOM_ENV_ prefix), so they bypass
	// `add`. The config stage's scoped JACAMAR_CI_CONFIG_STR wins over our
	// Init-time fallback, which only serves stages run before config has.
	for k, v := range p.State {
		env = append(env, k+"="+v)
	}
	if _, scoped := p.State[keyConfigState]; !scoped && d.configState != "" {
		env = append(env, keyConfigState+"="+d.configState)
	}
	return env
}
