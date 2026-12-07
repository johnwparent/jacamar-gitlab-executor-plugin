package executor

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"jacamar-plugin/internal/jacamar"
	"jacamar-plugin/internal/session"
)

// jobConn is the ExecutionStream returned by Connect. It bridges the Runner's
// streaming model to jacamar-auth's file-based run stage:
//
//   - Write accumulates the streamed job script into the build dir.
//   - CloseWrite signals end-of-script; it launches `jacamar-auth run ... reattach`
//     against the held allocation, wiring the process output into Read.
//   - Read serves job output and returns io.EOF once the job exits.
//   - ExitCode returns the job's exit code (after Read has reached EOF).
//
// This depends on the Runner half-closing the send side after writing the
// script and invoking CloseWrite (see the runner-side notes in the design doc):
// jacamar-auth needs a complete script file before it can srun it, and there is
// otherwise no end-of-script marker on the wire.
type jobConn struct {
	ctx    context.Context
	driver *jacamar.Driver
	sess   *session.Session

	// execDeadline is the shared, job-wide execution deadline (zero = none). It
	// is set by the executor on the first Connect and reused by every stage, so
	// the single execution_timeout bounds the whole job rather than each stage.
	execDeadline time.Time

	scriptPath string
	scriptFile *os.File

	outR *io.PipeReader
	outW *io.PipeWriter

	launch    sync.Once
	closeOnce sync.Once
	cancel    context.CancelFunc
	finished  chan struct{}
	exitCode  int
}

func newJobConn(ctx context.Context, driver *jacamar.Driver, sess *session.Session, execDeadline time.Time) (*jobConn, error) {
	scriptPath := filepath.Join(sess.BuildDir, jobScriptName)
	f, err := os.OpenFile(scriptPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, jobScriptPerm)
	if err != nil {
		return nil, fmt.Errorf("open job script: %w", err)
	}
	_ = f.Chmod(jobScriptPerm) // ensure perms despite umask
	pr, pw := io.Pipe()
	return &jobConn{
		ctx:          ctx,
		driver:       driver,
		sess:         sess,
		execDeadline: execDeadline,
		scriptPath:   scriptPath,
		scriptFile:   f,
		outR:         pr,
		outW:         pw,
		finished:     make(chan struct{}),
	}, nil
}

// Write receives job-script bytes from the Runner and appends them to the script
// file. It must not start the job (the script is not yet complete).
func (c *jobConn) Write(p []byte) (int, error) {
	return c.scriptFile.Write(p)
}

// CloseWrite marks the script complete and launches the execution phase. The
// Runner calls this once it has finished streaming the script.
func (c *jobConn) CloseWrite() error {
	c.start()
	return nil
}

func (c *jobConn) start() {
	c.launch.Do(func() {
		_ = c.scriptFile.Close()

		// Derive the execution context. A zero deadline means "no plugin-imposed
		// execution timeout" (bounded only by c.ctx and the scheduler). The
		// cancel is stored so Close can interrupt an in-flight run during teardown.
		var execCtx context.Context
		if c.execDeadline.IsZero() {
			execCtx, c.cancel = context.WithCancel(c.ctx)
		} else {
			execCtx, c.cancel = context.WithDeadline(c.ctx, c.execDeadline)
		}

		go func() {
			defer close(c.finished)
			defer c.cancel()

			code, err := c.driver.Run(execCtx, jacamar.Phase{
				Args:   []string{"run", c.scriptPath, stageBuildScript},
				Action: jacamar.ActionReattach,
				JobKey: c.sess.SchedulerJobKey,
				Vars:   c.sess.Variables,
				State:  c.sess.RawEnv(),
				Output: c.outW,
			})
			switch {
			case err != nil && execCtx.Err() == context.DeadlineExceeded:
				fmt.Fprintf(c.outW, "\njacamar-plugin: execution timed out after %ds\n", c.sess.ExecutionTimeout)
				code = 124
			case err != nil:
				fmt.Fprintf(c.outW, "\njacamar-plugin: execution error: %v\n", err)
				code = 1
			}
			c.exitCode = code
			_ = c.outW.Close() // signal EOF to Read
		}()
	})
}

// Read serves job output, blocking until the job (launched by CloseWrite) starts
// producing output; returns io.EOF once the job has exited.
func (c *jobConn) Read(p []byte) (int, error) {
	return c.outR.Read(p)
}

// ExitCode returns the job's exit code. It blocks until execution has finished,
// which the Runner guarantees by calling it only after Read has returned EOF.
func (c *jobConn) ExitCode() int {
	<-c.finished
	return c.exitCode
}

// Close tears down the stream. If the job was launched, it cancels the execution
// context and WAITS for the jacamar-auth process to actually exit before
// returning, so a subsequent allocation cancel / build-dir removal cannot race a
// still-winding-down reattach. If the job was never launched (e.g. the Runner
// aborted before CloseWrite), it just releases resources without hanging on
// ExitCode. Idempotent; concurrent callers (the Runner's Connect handler and
// Delete) block until the first finishes.
//
// The read side is closed FIRST. When the Runner cancels a job, the server-side
// output pump (gitlab-runner executors/plugin/grpc.go pumpPluginToStream) stops
// reading at its first failed Send, so nobody may be reading any more. io.Pipe
// is unbuffered: without this, the job's remaining output (exec's copier, or our
// own timeout notice) would block forever, the process wait would never return,
// and Close — and Delete behind it — would hang with the allocation unreleased.
func (c *jobConn) Close() error {
	c.closeOnce.Do(func() {
		launched := true
		c.launch.Do(func() {
			// start() never ran: mark finished so ExitCode does not block.
			launched = false
			_ = c.scriptFile.Close()
			c.exitCode = -1
			_ = c.outW.Close()
			close(c.finished)
		})
		// Make pending and future output writes fail fast instead of blocking.
		_ = c.outR.Close()
		if launched {
			if c.cancel != nil {
				c.cancel()
			}
			<-c.finished // wait for the jacamar-auth process to exit
		}
	})
	return nil
}
