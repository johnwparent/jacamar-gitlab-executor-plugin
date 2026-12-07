package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"strings"
	"time"
)

// fakeGitLab stands in for the one part of a GitLab instance jacamar needs: the
// job identity. Even under --no-auth, jacamar's config stage verifies the job's
// CI_JOB_JWT id_token — an RS256 signature checked against the JWKS it fetches
// from <CI_SERVER_URL>/oauth/discovery/keys, then the required claims and that
// job_id matches CI_JOB_ID (gljobctx-go, as used by jacamar-ci v0.27.1).
//
// So rather than bypass that check, the demo plays GitLab's part: it serves a
// JWKS on loopback and signs a token per job, and jacamar's real verification
// runs unmodified. Nothing here is a credential for anything else.
type fakeGitLab struct {
	key *rsa.PrivateKey
	kid string
	URL string // the CI_SERVER_URL jobs are given
}

func startFakeGitLab() (*fakeGitLab, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, fmt.Errorf("generate signing key: %w", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	g := &fakeGitLab{key: key, kid: "demo-signing-key", URL: "http://" + ln.Addr().String()}

	mux := http.NewServeMux()
	mux.HandleFunc("/oauth/discovery/keys", g.serveJWKS)
	go func() { _ = http.Serve(ln, mux) }()
	return g, nil
}

// serveJWKS publishes the public half of the signing key, as GitLab does.
func (g *fakeGitLab) serveJWKS(w http.ResponseWriter, _ *http.Request) {
	pub := g.key.PublicKey
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"keys": []map[string]string{{
			"kty": "RSA",
			"alg": "RS256",
			"use": "sig",
			"kid": g.kid,
			"n":   b64(pub.N.Bytes()),
			"e":   b64(big.NewInt(int64(pub.E)).Bytes()),
		}},
	})
}

// jobToken mints the id_token GitLab would issue for a job (shape per GitLab's
// CI_JOB_JWT / id_tokens claims). The ids are strings, as GitLab emits them.
func (g *fakeGitLab) jobToken(jobID string) (string, error) {
	now := time.Now()
	claims := map[string]any{
		"namespace_id":    "1",
		"namespace_path":  "demo",
		"project_id":      "1",
		"project_path":    "demo/timeout-split",
		"user_id":         "1",
		"user_login":      "harness",
		"user_email":      "harness@example.com",
		"pipeline_id":     "1",
		"pipeline_source": "push",
		"job_id":          jobID,
		"ref":             "main",
		"ref_type":        "branch",
		"ref_protected":   "false",
		"iss":             g.URL,
		"aud":             g.URL,
		"sub":             "project_path:demo/timeout-split:ref_type:branch:ref:main",
		"iat":             now.Unix(),
		"nbf":             now.Add(-5 * time.Second).Unix(),
		// Long enough to outlast any scheduling wait in the demo.
		"exp": now.Add(2 * time.Hour).Unix(),
	}
	header := map[string]string{"alg": "RS256", "typ": "JWT", "kid": g.kid}

	hb, err := json.Marshal(header)
	if err != nil {
		return "", err
	}
	cb, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signingInput := b64(hb) + "." + b64(cb)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, g.key, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign job token: %w", err)
	}
	return strings.Join([]string{signingInput, b64(sig)}, "."), nil
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
