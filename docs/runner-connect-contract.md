# Runner-side changes for the Connect script contract

> **Status: committed on the `plugin-executor` branch (MR 6705) and pushed to
> `origin/plugin-executor`** — they are part of 6705 and need no separate PR; they
> merge when 6705 does. Validated end-to-end by `internal/executor/e2e_test.go`,
> which drives the plugin through the Runner's real `GRPCServer`/`GRPCClient`
> in-process, and the Runner's own `executors/plugin` tests still pass. The four
> edits below are what landed (three described originally, plus the reference-stub
> update in §4); the live code is in `grpc.go` (`closeWrite` + `bidiStreamAdapter`),
> `plugin.go`, and `stub/main.go`.


This plugin fronts `jacamar-auth`, whose `run` stage executes a **script file**
(`jacamar-auth run <script_path> <stage>`). It therefore needs the **complete**
job script before it can launch `srun`/`reattach`.

The current plugin-executor Connect flow (gitlab-runner MR 6705) streams the
script into the execution stream and **never half-closes the send side** — it
relies on the plugin's stream returning EOF to end the job (a shell/stdin model).
There is no end-of-script marker, so a file-based executor like Jacamar cannot
tell when the script is done.

The plugin resolves this with a `CloseWrite()` half-close signal on its
`ExecutionStream` (see `internal/executor/jobconn.go`). Three small,
coordinated changes are needed in `gitlab-runner/executors/plugin` to drive it.

## 1. `bidiStreamAdapter` — expose a half-close (`grpc.go`)

```go
func (b *bidiStreamAdapter) CloseWrite() error { return b.stream.CloseSend() }
```

(Optionally add `CloseWrite() error` to the `ExecutionStream` interface so it is
part of the contract rather than a type assertion.)

## 2. `executeJob` — half-close after writing the script (`plugin.go`)

```go
go func() {
	_, err := io.WriteString(conn, cmd.Script)
	if err != nil {
		errCh <- fmt.Errorf("stream write error: %w", err)
		return
	}
	// Signal end-of-script so file-based plugins can execute.
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	errCh <- nil
}()
```

## 3. `pumpStreamToPlugin` — forward the half-close, don't end Connect (`grpc.go`)

On input EOF, half-close the plugin's stream and return **without** signalling
`errChan`, so `GRPCServer.Connect` finishes only when the *output* side
(`pumpPluginToStream`) reaches EOF and sends the exit code.

```go
func pumpStreamToPlugin(stream pb.Executor_ConnectServer, rwc ExecutionStream, errChan chan<- error) {
	for {
		msg, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				// Client finished sending the script; half-close input so the
				// plugin can run it. Connect ends on the output side, not here.
				if cw, ok := rwc.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
				}
				return
			}
			errChan <- err
			return
		}
		if data := msg.GetData(); len(data) > 0 {
			if _, writeErr := rwc.Write(data); writeErr != nil {
				errChan <- writeErr
				return
			}
		}
	}
}
```

`GRPCServer.Connect` itself is unchanged (`return <-errChan`): with the above,
only `pumpPluginToStream` signals completion on the happy path.

## 4. Reference stub — echo must end on half-close (`stub/main.go`)

The reference `echoConn` relied on the old behavior where input-EOF ended
`Connect`; with §3 it must terminate its own read side on half-close instead, or
it would hang. Added:

```go
func (e *echoConn) CloseWrite() error { return e.writer.Close() }
```

## Why this is safe for shell-style plugins too

A shell executor can implement `CloseWrite()` as "close the shell's stdin,"
which is the natural end-of-input for an interactive shell — so this signal is
meaningful for both streaming and file-based executors. Plugins that don't
implement `CloseWrite()` simply don't receive the half-close.

## Validation

- `internal/executor/e2e_test.go` — full path through the real Runner gRPC:
  `Create` (allocate) → `Connect` (write → `CloseWrite` → stream output → exit
  code) → `Delete`, against a fake `jacamar-auth` shim.
- `internal/executor/executor_integration_test.go` — the scheduling/execution
  timeout split, driving the `ExecutionStream` directly.
- The Runner's own `executors/plugin` package tests still pass with these edits.
