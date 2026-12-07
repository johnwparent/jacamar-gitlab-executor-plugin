package executor

import "testing"

// TestParseConfigState covers the config stage's stdout: the JSON payload line is
// found among other output, and a payload without job state is an error.
func TestParseConfigState(t *testing.T) {
	out := "some notice\n{\"builds_dir\":\"/b\",\"job_env\":{\"JACAMAR_CI_BASE_DIR\":\"/x\"}}\n"
	state, err := parseConfigState([]byte(out))
	if err != nil || state["JACAMAR_CI_BASE_DIR"] != "/x" {
		t.Fatalf("parseConfigState = %v, %v", state, err)
	}
	for _, bad := range []string{"", "no json here", `{"builds_dir":"/b"}`, `{not json`} {
		if _, err := parseConfigState([]byte(bad)); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}
