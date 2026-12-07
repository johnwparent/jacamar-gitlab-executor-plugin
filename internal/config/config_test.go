package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNewDefaults(t *testing.T) {
	cfg, err := New([]string{"jacamar_auth_path=/bin/x", "jacamar_config=/etc/x.toml"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if cfg.JacamarAuthPath != "/bin/x" || cfg.JacamarConfig != "/etc/x.toml" {
		t.Fatalf("unexpected parsed paths: %+v", cfg)
	}
	if cfg.SchedulingTimeout != DefaultSchedulingTimeout ||
		cfg.ExecutionTimeout != DefaultExecutionTimeout ||
		cfg.CleanupTimeout != DefaultCleanupTimeout {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
}

func TestNewExplicitTimeouts(t *testing.T) {
	// A leading "--" is tolerated on entries.
	cfg, err := New([]string{"--jacamar_auth_path=a", "jacamar_config=b", "scheduling_timeout=120", "execution_timeout=45"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if cfg.SchedulingTimeout != 120 || cfg.ExecutionTimeout != 45 {
		t.Fatalf("explicit timeouts not honored: %+v", cfg)
	}
	// Unset timeout still defaults.
	if cfg.CleanupTimeout != DefaultCleanupTimeout {
		t.Fatalf("cleanup default not applied: %+v", cfg)
	}
}

// TestNewExplicitZeroTimeouts guards that an explicitly set 0 is honored (meaning
// "no plugin-imposed deadline") rather than being silently coerced to the
// built-in default.
func TestNewExplicitZeroTimeouts(t *testing.T) {
	cfg, err := New([]string{
		"jacamar_auth_path=a", "jacamar_config=b",
		"scheduling_timeout=0", "execution_timeout=0", "cleanup_timeout=0",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if cfg.SchedulingTimeout != 0 || cfg.ExecutionTimeout != 0 || cfg.CleanupTimeout != 0 {
		t.Fatalf("explicit 0 timeouts were overwritten by defaults: %+v", cfg)
	}
}

func TestNewNoConfig(t *testing.T) {
	// No entries yields defaults but fails validation (missing required).
	cfg, err := New(nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for missing required fields")
	}
}

func TestNewBadEntries(t *testing.T) {
	for _, bad := range [][]string{
		{"no_equals_sign"},
		{"unknown_key=x"},
		{"scheduling_timeout=notanint"},
	} {
		if _, err := New(bad); err == nil {
			t.Errorf("expected error parsing %v", bad)
		}
	}
}

func TestValidateOK(t *testing.T) {
	dir := t.TempDir()
	auth := filepath.Join(dir, "jacamar-auth")
	conf := filepath.Join(dir, "jacamar.toml")
	for _, p := range []string{auth, conf} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &JacamarConfig{JacamarAuthPath: auth, JacamarConfig: conf}
	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateMissingPaths(t *testing.T) {
	cfg := &JacamarConfig{JacamarAuthPath: "/no/such/auth", JacamarConfig: "/no/such/toml"}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for nonexistent paths")
	}
}
