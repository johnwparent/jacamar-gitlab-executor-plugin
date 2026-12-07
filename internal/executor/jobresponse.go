package executor

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"
)

// jobResponseName is the file, inside the per-job build dir, that holds the job
// payload exposed to jacamar as JOB_RESPONSE_FILE.
const jobResponseName = "job_response.json"

// runnerOnlyVars are job variables the Runner generates itself, which the server
// never sends in the job payload. jacamar treats their presence in
// JOB_RESPONSE_FILE as tampering (envparser.secondaryVerification), so a payload
// synthesized from the job's variables must leave them out.
var runnerOnlyVars = map[string]bool{
	"CI_RUNNER_SHORT_TOKEN":    true,
	"CI_CONCURRENT_ID":         true,
	"CI_CONCURRENT_PROJECT_ID": true,
	"CI_BUILDS_DIR":            true,
	"CI_PROJECT_DIR":           true,
}

// jobResponse mirrors the subset of GitLab's job payload that jacamar reads from
// JOB_RESPONSE_FILE (envparser.JobResponse, jacamar-ci v0.27.1).
type jobResponse struct {
	ID         int64         `json:"id"`
	Token      string        `json:"token"`
	GitInfo    jobGitInfo    `json:"git_info"`
	Image      jobImage      `json:"image"`
	Variables  []jobVariable `json:"variables"`
	RunnerInfo jobRunnerInfo `json:"runner_info"`
}

type jobGitInfo struct {
	RepoURL string `json:"repo_url"`
	Ref     string `json:"ref"`
	RefType string `json:"ref_type"`
	Sha     string `json:"sha"`
}

type jobImage struct {
	Name string `json:"name,omitempty"`
}

type jobVariable struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type jobRunnerInfo struct {
	Timeout int `json:"timeout"`
}

// writeJobResponse writes the job payload for jacamar's JOB_RESPONSE_FILE into
// dir and returns its path. The file carries the job token, so it is readable
// by its owner only (jacamar-auth reads it before downscoping).
func writeJobResponse(dir string, creds runnerplugin.Credentials) (string, error) {
	payload, err := jobResponsePayload(creds)
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, jobResponseName)
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		return "", fmt.Errorf("write job response: %w", err)
	}
	return path, nil
}

// jobResponsePayload returns the payload jacamar expects in JOB_RESPONSE_FILE.
//
// A custom executor receives the server's raw job payload, and jacamar
// cross-checks it against the job's environment to detect tampering. The
// plugin-executor framework documents Credentials.StatePayload as that raw
// payload; when it carries a JSON job payload it is passed through verbatim.
// Today the Runner sends only the job token there, so the payload is instead
// synthesized from the job's variables. That satisfies jacamar, but its tamper
// check then compares values derived from the same variables it verifies, so it
// guards less than it does under the custom executor.
func jobResponsePayload(creds runnerplugin.Credentials) ([]byte, error) {
	if raw := bytes.TrimSpace(creds.StatePayload); len(raw) > 0 && raw[0] == '{' && json.Valid(raw) {
		return raw, nil
	}

	id, err := strconv.ParseInt(creds.JobID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("job id %q is not numeric, as jacamar requires", creds.JobID)
	}
	vars := creds.Variables
	token := vars["CI_JOB_TOKEN"]
	if token == "" {
		token = string(bytes.TrimSpace(creds.StatePayload)) // the Runner's StatePayload is the job token
	}

	resp := jobResponse{
		ID:    id,
		Token: token,
		GitInfo: jobGitInfo{
			RepoURL: repoURL(vars, token),
			Ref:     vars["CI_COMMIT_REF_NAME"],
			RefType: "branch",
			Sha:     vars["CI_COMMIT_SHA"],
		},
		Image: jobImage{Name: vars["CI_JOB_IMAGE"]},
	}
	if vars["CI_COMMIT_TAG"] != "" {
		resp.GitInfo.RefType = "tag"
	}
	if t, err := strconv.Atoi(vars["CI_JOB_TIMEOUT"]); err == nil {
		resp.RunnerInfo.Timeout = t
	}

	keys := make([]string, 0, len(vars))
	for k := range vars {
		if !runnerOnlyVars[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	resp.Variables = make([]jobVariable, 0, len(keys))
	for _, k := range keys {
		resp.Variables = append(resp.Variables, jobVariable{Key: k, Value: vars[k]})
	}

	return json.Marshal(resp)
}

// repoURL returns the job's authenticated clone URL. jacamar requires it to start
// with <scheme>://gitlab-ci-token:<token>@<CI_SERVER_URL host+path>. The Runner
// sets CI_REPOSITORY_URL to exactly that; otherwise it is rebuilt from
// CI_SERVER_URL and CI_PROJECT_PATH.
func repoURL(vars map[string]string, token string) string {
	if u := vars["CI_REPOSITORY_URL"]; u != "" {
		return u
	}
	server, err := url.Parse(vars["CI_SERVER_URL"])
	if err != nil || server.Scheme == "" || server.Host == "" {
		return ""
	}
	return fmt.Sprintf("%s://gitlab-ci-token:%s@%s/%s.git",
		server.Scheme, token,
		strings.TrimSuffix(server.Host+server.Path, "/"),
		strings.Trim(vars["CI_PROJECT_PATH"], "/"))
}
