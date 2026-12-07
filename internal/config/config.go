// Package config models the plugin's [runners.plugin] configuration block,
// built from the Runner's free-form plugin_config []string.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Default per-phase timeouts (seconds). The whole point of this plugin is that
// scheduling (queue wait) and execution are bounded independently, so these are
// deliberately separate knobs rather than one job timeout.
//
// A default is applied only when the key is ABSENT from plugin_config. An
// explicitly set 0 is honored and means "no plugin-imposed deadline" for that
// phase (bounded only by the scheduler's own limits), so operators can opt out
// of a budget rather than silently receiving the default.
const (
	DefaultSchedulingTimeout = 3600
	DefaultExecutionTimeout  = 3600
	DefaultCleanupTimeout    = 600
)

// JacamarConfig is the plugin-specific configuration supplied under
// [runners.plugin] in the Runner TOML and delivered to Init as JSON.
type JacamarConfig struct {
	// JacamarAuthPath is the path to the jacamar-auth binary the plugin shells
	// out to for every phase.
	JacamarAuthPath string `json:"jacamar_auth_path"`
	// JacamarConfig is the path to Jacamar's own custom-config TOML.
	JacamarConfig string `json:"jacamar_config"`
	// Scheduler is an optional hint (e.g. "slurm"); Jacamar's own config is
	// authoritative.
	Scheduler string `json:"scheduler,omitempty"`
	// SchedulingTimeout bounds Create: how long to wait for the batch
	// allocation to reach RUNNING before giving up (seconds).
	SchedulingTimeout int `json:"scheduling_timeout,omitempty"`
	// ExecutionTimeout bounds Connect: how long the job may run inside the
	// allocation (seconds).
	ExecutionTimeout int `json:"execution_timeout,omitempty"`
	// CleanupTimeout bounds Delete: allocation cancellation + after_script.
	CleanupTimeout int `json:"cleanup_timeout,omitempty"`
	// BuildsDir optionally roots per-job build directories in a location the
	// downscoped target user can access (e.g. a shared filesystem). When empty,
	// the OS temp dir is used.
	BuildsDir string `json:"builds_dir,omitempty"`
	// NoAuth drives the plain `jacamar` binary as `jacamar --no-auth …` instead
	// of jacamar-auth: identical executor and scheduler-action behavior, minus
	// authorization and downscoping (the job runs as the plugin's own user). For
	// single-user deployments and demos that have no GitLab to verify job tokens.
	NoAuth bool `json:"no_auth,omitempty"`

	// provided records which keys were explicitly set in plugin_config, so
	// applyDefaults can distinguish "unset" from an explicit 0.
	provided map[string]bool
}

// New builds a JacamarConfig from the Runner's `[runners.plugin].plugin_config`
// entries and applies defaults.
//
// The Runner's plugin block (common/config.go PluginConfig) only carries
// `plugin_path` and a free-form `plugin_config` []string ("arguments for the
// plugin to configure itself"). There is no structured slot for our settings, so
// we encode them as `key=value` entries, e.g.:
//
//	[runners.plugin]
//	  plugin_path   = "/opt/bin/jacamar-plugin"
//	  plugin_config = ["jacamar_auth_path=/opt/jacamar/bin/jacamar-auth",
//	                   "jacamar_config=/etc/gitlab-runner/jacamar.toml",
//	                   "scheduling_timeout=3600"]
func New(pluginConfig []string) (*JacamarConfig, error) {
	cfg := &JacamarConfig{provided: make(map[string]bool)}
	if err := cfg.applyArgs(pluginConfig); err != nil {
		return nil, err
	}
	cfg.applyDefaults()
	return cfg, nil
}

// applyArgs interprets the plugin_config entries as `key=value` (a leading
// "--" is tolerated).
func (c *JacamarConfig) applyArgs(args []string) error {
	for _, arg := range args {
		kv := strings.TrimPrefix(strings.TrimSpace(arg), "--")
		key, val, ok := strings.Cut(kv, "=")
		if !ok {
			return fmt.Errorf("plugin_config entry %q is not key=value", arg)
		}
		key = strings.TrimSpace(key)
		switch key {
		case "jacamar_auth_path", "jacamar_path":
			// jacamar_path reads better when no_auth points it at `jacamar`.
			c.JacamarAuthPath = val
		case "no_auth":
			b, err := strconv.ParseBool(strings.TrimSpace(val))
			if err != nil {
				return fmt.Errorf("plugin_config no_auth must be a boolean: %w", err)
			}
			c.NoAuth = b
		case "jacamar_config":
			c.JacamarConfig = val
		case "scheduler":
			c.Scheduler = val
		case "builds_dir":
			c.BuildsDir = val
		case "scheduling_timeout":
			if err := parseIntInto(&c.SchedulingTimeout, key, val); err != nil {
				return err
			}
			c.provided[key] = true
		case "execution_timeout":
			if err := parseIntInto(&c.ExecutionTimeout, key, val); err != nil {
				return err
			}
			c.provided[key] = true
		case "cleanup_timeout":
			if err := parseIntInto(&c.CleanupTimeout, key, val); err != nil {
				return err
			}
			c.provided[key] = true
		default:
			return fmt.Errorf("unknown plugin_config key %q", key)
		}
	}
	return nil
}

func parseIntInto(dst *int, key, val string) error {
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return fmt.Errorf("plugin_config %s must be an integer: %w", key, err)
	}
	*dst = n
	return nil
}

// applyDefaults fills in defaults for timeouts that were NOT explicitly set. An
// explicit 0 is preserved (it means "no plugin-imposed deadline"); only an
// absent key gets the default.
func (c *JacamarConfig) applyDefaults() {
	if !c.provided["scheduling_timeout"] {
		c.SchedulingTimeout = DefaultSchedulingTimeout
	}
	if !c.provided["execution_timeout"] {
		c.ExecutionTimeout = DefaultExecutionTimeout
	}
	if !c.provided["cleanup_timeout"] {
		c.CleanupTimeout = DefaultCleanupTimeout
	}
}

// Validate ensures required fields are set, referenced paths exist, and
// timeouts are non-negative (0 is legal and disables that phase's deadline).
// All problems are reported together.
func (c *JacamarConfig) Validate() error {
	var errs []error

	if c.JacamarAuthPath == "" {
		errs = append(errs, errors.New("jacamar_auth_path is required"))
	} else if _, err := os.Stat(c.JacamarAuthPath); err != nil {
		errs = append(errs, fmt.Errorf("jacamar_auth_path %q: %w", c.JacamarAuthPath, err))
	}

	if c.JacamarConfig == "" {
		errs = append(errs, errors.New("jacamar_config is required"))
	} else if _, err := os.Stat(c.JacamarConfig); err != nil {
		errs = append(errs, fmt.Errorf("jacamar_config %q: %w", c.JacamarConfig, err))
	}

	if c.SchedulingTimeout < 0 {
		errs = append(errs, errors.New("scheduling_timeout must be >= 0"))
	}
	if c.ExecutionTimeout < 0 {
		errs = append(errs, errors.New("execution_timeout must be >= 0"))
	}
	if c.CleanupTimeout < 0 {
		errs = append(errs, errors.New("cleanup_timeout must be >= 0"))
	}

	return errors.Join(errs...)
}
