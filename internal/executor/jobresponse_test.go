package executor

import (
	"encoding/json"
	"strings"
	"testing"

	runnerplugin "gitlab.com/gitlab-org/gitlab-runner/executors/plugin"
)

// TestJobResponseSynthesized guards the payload synthesized from job variables
// against jacamar's tamper checks (envparser.secondaryVerification): id and token
// match the job, the clone URL embeds token and server, and runner-only
// variables are absent.
func TestJobResponseSynthesized(t *testing.T) {
	creds := runnerplugin.Credentials{
		JobID:        "42",
		StatePayload: []byte("tok123"), // what the Runner sends today: the job token
		Variables: map[string]string{
			"CI_SERVER_URL":            "https://gitlab.example.com/sub",
			"CI_PROJECT_PATH":          "grp/proj",
			"CI_JOB_TIMEOUT":           "3600",
			"CI_RUNNER_SHORT_TOKEN":    "abcd1234",
			"CI_CONCURRENT_PROJECT_ID": "0",
			"FOO":                      "bar",
		},
	}
	raw, err := jobResponsePayload(creds)
	if err != nil {
		t.Fatalf("jobResponsePayload: %v", err)
	}
	var got jobResponse
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.ID != 42 || got.Token != "tok123" || got.RunnerInfo.Timeout != 3600 {
		t.Errorf("id/token/timeout = %d/%q/%d", got.ID, got.Token, got.RunnerInfo.Timeout)
	}
	if want := "https://gitlab-ci-token:tok123@gitlab.example.com/sub/grp/proj.git"; got.GitInfo.RepoURL != want {
		t.Errorf("repo_url = %q, want %q", got.GitInfo.RepoURL, want)
	}
	for _, v := range got.Variables {
		if runnerOnlyVars[v.Key] {
			t.Errorf("payload contains runner-only variable %s", v.Key)
		}
	}
	if !strings.Contains(string(raw), `"key":"FOO"`) {
		t.Errorf("payload dropped job variable FOO: %s", raw)
	}
}

// TestJobResponsePassthrough: a StatePayload that is a JSON job payload (the
// documented plugin-executor contract) is handed to jacamar verbatim.
func TestJobResponsePassthrough(t *testing.T) {
	payload := `{"id":7,"token":"t","git_info":{"repo_url":"x"}}`
	raw, err := jobResponsePayload(runnerplugin.Credentials{JobID: "7", StatePayload: []byte(payload)})
	if err != nil || string(raw) != payload {
		t.Fatalf("got %s, %v; want the raw payload unchanged", raw, err)
	}
}

// TestJobResponseNonNumericID: jacamar requires a numeric job id.
func TestJobResponseNonNumericID(t *testing.T) {
	if _, err := jobResponsePayload(runnerplugin.Credentials{JobID: "abc"}); err == nil {
		t.Fatal("expected an error for a non-numeric job id")
	}
}
