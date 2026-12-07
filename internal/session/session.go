// Package session holds per-job state that must survive across the separate
// Create (scheduling), Connect (execution) and Delete (teardown) RPCs. The
// Runner threads a stable per-job Credentials object (keyed by JobID) through
// all three, so JobID is our session key.
package session

import (
	"sync"
	"time"
)

// Session is the resolved per-job state established at Create and consumed by
// Connect and Delete.
type Session struct {
	JobID           string
	SchedulerJobKey string
	BuildDir        string
	Variables       map[string]string

	// StateEnv is the job's stateful environment from jacamar's config stage
	// (its job_env: JACAMAR_CI_* variables, including the scoped
	// JACAMAR_CI_CONFIG_STR). Every later stage needs it — prepare and run
	// refuse to start without it — so it is passed to each invocation raw.
	StateEnv map[string]string

	// JobResponseFile is the job payload file exposed to jacamar as
	// JOB_RESPONSE_FILE (the custom executor's contract since Runner 14.1).
	JobResponseFile string

	SchedulingTimeout int
	ExecutionTimeout  int
	CleanupTimeout    int

	// ExecutionDeadline is the single wall-clock deadline for the job's execution
	// across all build stages. The Runner calls Connect once per stage, so the
	// clock is started on the first stage and shared by the rest — otherwise each
	// stage would get a fresh execution_timeout. Zero means unset.
	ExecutionDeadline time.Time
}

// RawEnv is the environment every jacamar stage of this job receives unprefixed:
// the config stage's state and JOB_RESPONSE_FILE.
func (s *Session) RawEnv() map[string]string {
	env := make(map[string]string, len(s.StateEnv)+1)
	for k, v := range s.StateEnv {
		env[k] = v
	}
	if s.JobResponseFile != "" {
		env["JOB_RESPONSE_FILE"] = s.JobResponseFile
	}
	return env
}

// Store is a concurrency-safe, in-memory registry of active job sessions.
//
// In-memory is sufficient while the plugin process outlives each job's
// Create/Connect/Delete sequence. Persisting to disk (to survive a plugin
// restart mid-job) is a follow-up.
type Store struct {
	mu      sync.Mutex
	byJobID map[string]*Session
}

func NewStore() *Store {
	return &Store{byJobID: make(map[string]*Session)}
}

func (s *Store) Put(sess *Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byJobID[sess.JobID] = sess
}

func (s *Store) Get(jobID string) (*Session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.byJobID[jobID]
	return sess, ok
}

func (s *Store) Delete(jobID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byJobID, jobID)
}
