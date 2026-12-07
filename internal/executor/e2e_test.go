package executor_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	goplugin "github.com/hashicorp/go-plugin"
	"gitlab.com/gitlab-org/gitlab-runner/common"
	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"

	"jacamar-plugin/internal/executor"
)

// TestEndToEndThroughRunnerGRPC drives the plugin through the Runner's real
// GRPCServer/GRPCClient (in-process gRPC), proving the full wire path including
// the Connect half-close (CloseWrite) added to the Runner. This is the contract
// the amended gitlab-runner executes.
func TestEndToEndThroughRunnerGRPC(t *testing.T) {
	dir := t.TempDir()
	shim := filepath.Join(dir, "jacamar-auth")
	if err := os.WriteFile(shim, []byte(fakeAuthShim), 0o755); err != nil {
		t.Fatal(err)
	}
	conf := filepath.Join(dir, "jacamar.toml")
	if err := os.WriteFile(conf, []byte("# dummy\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Real gRPC link between the plugin's server (our Executor) and the Runner's
	// client, using the Runner's own ExecutorGRPCPlugin wiring.
	plugins := map[string]goplugin.Plugin{
		runnerplugin.ExecutorPluginName: &runnerplugin.ExecutorGRPCPlugin{Impl: executor.New()},
	}
	client, _ := goplugin.TestPluginGRPCConn(t, false, plugins)
	defer client.Close()

	raw, err := client.Dispense(runnerplugin.ExecutorPluginName)
	if err != nil {
		t.Fatalf("dispense: %v", err)
	}
	exec := raw.(runnerplugin.ExecutorPlugin)

	ctx := context.Background()

	var cfg common.RunnerConfig
	cfg.Plugin = &common.PluginConfig{PluginConfig: []string{
		"jacamar_auth_path=" + shim,
		"jacamar_config=" + conf,
	}}
	if err := exec.Init(ctx, nil, cfg); err != nil {
		t.Fatalf("Init: %v", err)
	}

	creds := runnerplugin.Credentials{
		JobID:     "99",
		Variables: map[string]string{"SHIM_EXIT_CODE": "5"},
	}

	// Create = scheduling phase (fast allocate under a generous budget).
	var createOut strings.Builder
	opts := runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 30}
	if err := exec.Create(ctx, creds, "res-1", &createOut, opts); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !strings.Contains(createOut.String(), "RUNNING") {
		t.Fatalf("expected allocation output over the wire, got: %q", createOut.String())
	}

	// Connect = execution phase, driven exactly like the Runner's executeJob:
	// stream the script, half-close, then read output + exit code.
	conn, err := exec.Connect(ctx, creds)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	go func() {
		_, _ = io.WriteString(conn, "echo hello-e2e")
		if cw, ok := conn.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()

	out, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	code := conn.ExitCode()

	if code != 5 {
		t.Fatalf("exit code over the wire = %d, want 5", code)
	}
	if !strings.Contains(string(out), "exec: echo hello-e2e") {
		t.Fatalf("expected job output streamed over the wire, got: %q", string(out))
	}

	if err := exec.Delete(ctx, creds); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}

// TestCancelledJobTearsDownThroughRunnerGRPC: the Runner cancels a job while it is
// still producing output, then cleans up with Delete. The server's output pump
// stops at its first failed Send, so the plugin must not wait for the rest of the
// output to drain: Delete must return, and must still release the allocation.
func TestCancelledJobTearsDownThroughRunnerGRPC(t *testing.T) {
	dir := t.TempDir()
	shim := filepath.Join(dir, "jacamar-auth")
	if err := os.WriteFile(shim, []byte(fakeAuthShim), 0o755); err != nil {
		t.Fatal(err)
	}
	conf := filepath.Join(dir, "jacamar.toml")
	if err := os.WriteFile(conf, []byte("# dummy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "allocation-cancelled")

	plugins := map[string]goplugin.Plugin{
		runnerplugin.ExecutorPluginName: &runnerplugin.ExecutorGRPCPlugin{Impl: executor.New()},
	}
	client, _ := goplugin.TestPluginGRPCConn(t, false, plugins)
	defer client.Close()
	raw, err := client.Dispense(runnerplugin.ExecutorPluginName)
	if err != nil {
		t.Fatalf("dispense: %v", err)
	}
	exec := raw.(runnerplugin.ExecutorPlugin)

	var cfg common.RunnerConfig
	cfg.Plugin = &common.PluginConfig{PluginConfig: []string{
		"jacamar_auth_path=" + shim,
		"jacamar_config=" + conf,
	}}
	if err := exec.Init(context.Background(), nil, cfg); err != nil {
		t.Fatalf("Init: %v", err)
	}

	creds := runnerplugin.Credentials{
		JobID:     "101",
		Variables: map[string]string{"SHIM_SPAM": "1", "SHIM_CANCEL_MARKER": marker},
	}
	opts := runnerplugin.WorkloadOptions{"scheduling_timeout": 30, "execution_timeout": 60}
	if err := exec.Create(context.Background(), creds, "res-1", io.Discard, opts); err != nil {
		t.Fatalf("Create: %v", err)
	}

	connCtx, cancel := context.WithCancel(context.Background())
	conn, err := exec.Connect(connCtx, creds)
	if err != nil {
		cancel()
		t.Fatalf("Connect: %v", err)
	}
	_, _ = io.WriteString(conn, "echo busy")
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	// The job is streaming; then the Runner cancels it and stops reading.
	if _, err := io.ReadAtLeast(conn, make([]byte, 1024), 1); err != nil {
		cancel()
		t.Fatalf("expected streamed output before cancelling: %v", err)
	}
	cancel()
	_ = conn.Close()

	if !returnsWithin(20*time.Second, func() { _ = exec.Delete(context.Background(), creds) }) {
		t.Fatal("Delete hung after the Runner cancelled a streaming job")
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("Delete did not release the allocation: %v", err)
	}
}
