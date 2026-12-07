package jacamar

import (
	"context"
	"slices"
	"strings"
	"testing"
)

// TestBuildEnvUsesCustomEnvPrefix guards the contract that jacamar reads its
// user variables (including the scheduler action and job key) under the
// CUSTOM_ENV_ prefix. Setting the bare names is invisible to jacamar and
// silently falls back to the timeout-collapsing DefaultAction, so this must not
// regress.
func TestBuildEnvUsesCustomEnvPrefix(t *testing.T) {
	d := New("/bin/true", "/etc/jacamar.toml", "", false)
	env := d.buildEnv(Phase{
		Action: ActionAllocate,
		JobKey: "cijob42",
		// The token rides in Variables (as it does from the Runner) and must be
		// re-exported prefixed — jacamar-auth reads it for downscoping.
		Vars: map[string]string{"CI_JOB_ID": "42", "CI_JOB_TOKEN": "secret-token"},
	})

	want := []string{
		"CUSTOM_ENV_JACAMAR_SCHEDULER_ACTION=allocate",
		"CUSTOM_ENV_JACAMAR_SCHEDULER_JOB_KEY=cijob42",
		"CUSTOM_ENV_CI_JOB_TOKEN=secret-token",
		"CUSTOM_ENV_CI_JOB_ID=42",
	}
	for _, w := range want {
		if !slices.Contains(env, w) {
			t.Errorf("built env missing %q", w)
		}
	}

	// The bare (unprefixed) names must NOT be present, or jacamar's own config
	// might pick them up inconsistently.
	for _, bad := range []string{
		"JACAMAR_SCHEDULER_ACTION=allocate",
		"JACAMAR_SCHEDULER_JOB_KEY=cijob42",
	} {
		if slices.Contains(env, bad) {
			t.Errorf("built env should not contain bare %q", bad)
		}
	}
}

// TestBuildEnvThreadsConfigStateRaw guards that the jacamar config state is set
// on the RAW env var JACAMAR_CI_CONFIG_STR (run/prepare read it via os.Getenv,
// not GetUserVars), and is NOT CUSTOM_ENV_-prefixed.
func TestBuildEnvThreadsConfigStateRaw(t *testing.T) {
	d := New("/bin/true", "/etc/jacamar.toml", "YmFzZTY0LXRvbWw=", false)
	env := d.buildEnv(Phase{Action: ActionReattach, JobKey: "cijob1"})

	if !slices.Contains(env, "JACAMAR_CI_CONFIG_STR=YmFzZTY0LXRvbWw=") {
		t.Error("built env missing raw JACAMAR_CI_CONFIG_STR")
	}
	if slices.Contains(env, "CUSTOM_ENV_JACAMAR_CI_CONFIG_STR=YmFzZTY0LXRvbWw=") {
		t.Error("config state must NOT be CUSTOM_ENV_-prefixed")
	}

	// When no config state is provided, the var is absent.
	d2 := New("/bin/true", "/etc/jacamar.toml", "", false)
	for _, e := range d2.buildEnv(Phase{}) {
		if len(e) >= 21 && e[:21] == "JACAMAR_CI_CONFIG_STR" {
			t.Errorf("unexpected config-state var with empty state: %q", e)
		}
	}
}

// TestNoAuthPrependsFlag guards that no_auth drives `jacamar --no-auth <stage…>`:
// the flag is global and must precede the subcommand.
func TestNoAuthPrependsFlag(t *testing.T) {
	var out strings.Builder
	d := New("/bin/echo", "/etc/jacamar.toml", "", true)
	if _, err := d.Run(context.Background(), Phase{Args: []string{"run", "/s.sh", "build_script"}, Output: &out}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := strings.TrimSpace(out.String()); got != "--no-auth run /s.sh build_script" {
		t.Fatalf("argv = %q, want --no-auth before the subcommand", got)
	}
}

// TestBuildEnvThreadsJobState guards that the config stage's job state is
// exported RAW, that its scoped JACAMAR_CI_CONFIG_STR replaces the Init-time
// fallback, and that JACAMAR_CI_* inherited from the plugin's own environment
// never leaks into a job.
func TestBuildEnvThreadsJobState(t *testing.T) {
	t.Setenv("JACAMAR_CI_BASE_DIR", "/inherited/stale")
	d := New("/bin/true", "/etc/jacamar.toml", "ZnVsbA==", false)
	env := d.buildEnv(Phase{State: map[string]string{
		"JACAMAR_CI_BASE_DIR":   "/job/base",
		"JACAMAR_CI_CONFIG_STR": "c2NvcGVk",
	}})

	for _, want := range []string{"JACAMAR_CI_BASE_DIR=/job/base", "JACAMAR_CI_CONFIG_STR=c2NvcGVk"} {
		if !slices.Contains(env, want) {
			t.Errorf("built env missing %q", want)
		}
	}
	for _, bad := range []string{"JACAMAR_CI_BASE_DIR=/inherited/stale", "JACAMAR_CI_CONFIG_STR=ZnVsbA==", "CUSTOM_ENV_JACAMAR_CI_BASE_DIR=/job/base"} {
		if slices.Contains(env, bad) {
			t.Errorf("built env should not contain %q", bad)
		}
	}
}
