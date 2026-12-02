package doctor

import (
	"net/http"
	"regexp"
	"strings"
	"time"
)

// Status represents the outcome of a single diagnostic probe.
type Status string

const (
	StatusPass Status = "PASS"
	StatusWarn Status = "WARN"
	StatusFail Status = "FAIL"
	StatusSkip Status = "SKIP"
)

// CheckResult holds the deterministic outcome of one diagnostic check.
type CheckResult struct {
	ID          string         `json:"id"`
	Suite       string         `json:"suite"`
	Title       string         `json:"title"`
	Status      Status         `json:"status"`
	DurationMs  int64          `json:"duration_ms"`
	Summary     string         `json:"summary"`
	Remediation string         `json:"remediation,omitempty"`
	Details     map[string]any `json:"details,omitempty"`
}

// ReportSummary aggregates check counts and the deterministic CLI exit code.
type ReportSummary struct {
	Total    int `json:"total"`
	Pass     int `json:"pass"`
	Warn     int `json:"warn"`
	Fail     int `json:"fail"`
	Skip     int `json:"skip"`
	ExitCode int `json:"exit_code"`
}

// DoctorReport is the top-level structured diagnostic output of `medvfs doctor`.
type DoctorReport struct {
	Version     string        `json:"version"`
	Timestamp   time.Time     `json:"timestamp"`
	DurationMs  int64         `json:"duration_ms"`
	Environment string        `json:"environment"`
	Checks      []CheckResult `json:"checks"`
	Summary     ReportSummary `json:"summary"`
}

// Options configures `medvfs doctor` execution.
type Options struct {
	ConfigPath   string
	ProxiesPath  string
	HostOnly     bool
	CacheDir     string
	ProbeIO      bool
	ProbeHeaders bool
	Timeout      time.Duration
	Format       string // text | json | markdown | a2ui
	Strict       bool

	// Optional overrides for deterministic unit testing.
	HTTPClient    *http.Client
	PACSThreshold time.Duration
	ServePort     int
}

func (o *Options) withDefaults() Options {
	cp := *o
	if cp.Timeout <= 0 {
		cp.Timeout = 10 * time.Second
	}
	if cp.Format == "" {
		cp.Format = "text"
	}
	if cp.PACSThreshold <= 0 {
		cp.PACSThreshold = 600 * time.Millisecond
	}
	if cp.HTTPClient == nil {
		cp.HTTPClient = &http.Client{
			Timeout: cp.Timeout,
		}
	}
	return cp
}

var (
	dsnPasswordPattern = regexp.MustCompile(`([a-zA-Z0-9+.-]+://[^:/@\s]+):([^@\s]+)@`)
	bearerPattern      = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+`)
	jwtPattern         = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*\b`)
)

// RedactSecrets masks credentials, DSN passwords, Bearer tokens, and JWTs from diagnostic text.
func RedactSecrets(s string) string {
	if s == "" {
		return ""
	}
	out := dsnPasswordPattern.ReplaceAllString(s, "${1}:***@")
	out = bearerPattern.ReplaceAllString(out, "${1}[REDACTED]")
	out = jwtPattern.ReplaceAllString(out, "[REDACTED_JWT]")
	return strings.TrimSpace(out)
}
