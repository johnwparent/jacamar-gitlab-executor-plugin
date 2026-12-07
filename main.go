// Command jacamar-plugin is a GitLab Runner plugin executor (gitlab-runner
// MR 6705) that fronts the Jacamar HPC custom executor. It exists so HPC jobs
// can carry independent scheduling and execution timeouts: the Runner's Create
// call maps to acquiring a batch allocation, and Connect maps to running the job
// inside it — each bounded by its own timeout.
package main

import (
	"github.com/hashicorp/go-plugin"
	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"

	"jacamar-plugin/internal/executor"
)

func main() {
	plugin.Serve(&plugin.ServeConfig{
		HandshakeConfig: runnerplugin.Handshake,
		Plugins: map[string]plugin.Plugin{
			runnerplugin.ExecutorPluginName: &runnerplugin.ExecutorGRPCPlugin{Impl: executor.New()},
		},
		GRPCServer: plugin.DefaultGRPCServer,
	})
}
