package doctor

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

const (
	ansiReset  = "\033[0m"
	ansiGreen  = "\033[32m"
	ansiYellow = "\033[33m"
	ansiRed    = "\033[31m"
	ansiCyan   = "\033[36m"
	ansiBold   = "\033[1m"
	ansiDim    = "\033[2m"
)

// Render writes the DoctorReport in the requested format ("text", "json", "markdown", or "a2ui").
func Render(w io.Writer, r *DoctorReport, format string) error {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "text":
		return RenderText(w, r)
	case "json":
		return RenderJSON(w, r)
	case "markdown", "md":
		return RenderMarkdown(w, r)
	case "a2ui":
		return RenderA2UI(w, r)
	default:
		return fmt.Errorf("unsupported output format %q (expected text, json, markdown, or a2ui)", format)
	}
}

// RenderText writes an ANSI human-readable diagnostic report.
func RenderText(w io.Writer, r *DoctorReport) error {
	fmt.Fprintf(w, "%sMedVFS Doctor%s (%s) — env=%s%s%s · duration=%dms\n",
		ansiBold, ansiReset, r.Version, ansiCyan, r.Environment, ansiReset, r.DurationMs)
	fmt.Fprintln(w, strings.Repeat("─", 88))

	for _, c := range r.Checks {
		badge := statusBadgeANSI(c.Status)
		fmt.Fprintf(w, "  %-7s  %s  %-42s  %s (%dms)\n",
			c.ID, badge, truncate(c.Title, 42), RedactSecrets(c.Summary), c.DurationMs)
		if c.Remediation != "" && (c.Status == StatusWarn || c.Status == StatusFail) {
			fmt.Fprintf(w, "           %s↳ Fix:%s %s\n", ansiDim, ansiReset, RedactSecrets(c.Remediation))
		}
	}

	fmt.Fprintln(w, strings.Repeat("─", 88))
	fmt.Fprintf(w, "Summary: %s%d PASS%s · %s%d WARN%s · %s%d FAIL%s · %d SKIP  (exit=%d)\n",
		ansiGreen, r.Summary.Pass, ansiReset,
		ansiYellow, r.Summary.Warn, ansiReset,
		ansiRed, r.Summary.Fail, ansiReset,
		r.Summary.Skip, r.Summary.ExitCode,
	)
	return nil
}

// RenderJSON writes the structured DoctorReport as indented JSON.
func RenderJSON(w io.Writer, r *DoctorReport) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}

// RenderMarkdown writes a Markdown report suitable for Living Reports or GitHub Issues.
func RenderMarkdown(w io.Writer, r *DoctorReport) error {
	fmt.Fprintf(w, "### MedVFS Doctor Pre-Flight Report (`%s`)\n\n", r.Environment)
	fmt.Fprintf(w, "- **Summary:** %d PASS · %d WARN · %d FAIL · %d SKIP (exit `%d`, %dms)\n\n",
		r.Summary.Pass, r.Summary.Warn, r.Summary.Fail, r.Summary.Skip, r.Summary.ExitCode, r.DurationMs)
	fmt.Fprintln(w, "| Check | Suite | Status | Summary | Duration |")
	fmt.Fprintln(w, "| :--- | :--- | :--- | :--- | ---: |")
	for _, c := range r.Checks {
		fmt.Fprintf(w, "| `%s` | %s | **%s** | %s | %dms |\n",
			c.ID, c.Suite, c.Status, strings.ReplaceAll(RedactSecrets(c.Summary), "|", "\\|"), c.DurationMs)
	}

	var fixes []CheckResult
	for _, c := range r.Checks {
		if c.Remediation != "" && (c.Status == StatusWarn || c.Status == StatusFail) {
			fixes = append(fixes, c)
		}
	}
	if len(fixes) > 0 {
		fmt.Fprintln(w, "\n#### Actionable Remediations")
		for _, c := range fixes {
			fmt.Fprintf(w, "- **`%s` (%s):** %s\n", c.ID, c.Status, RedactSecrets(c.Remediation))
		}
	}
	return nil
}

// RenderA2UI writes a Server-Driven A2UI diagnostic card payload.
func RenderA2UI(w io.Writer, r *DoctorReport) error {
	severity := "success"
	if r.Summary.Fail > 0 {
		severity = "error"
	} else if r.Summary.Warn > 0 {
		severity = "warning"
	}
	payload := map[string]any{
		"type":      "a2ui_card",
		"component": "MedvfsDoctorReport",
		"severity":  severity,
		"report":    r,
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(payload)
}

func statusBadgeANSI(s Status) string {
	switch s {
	case StatusPass:
		return ansiGreen + "[PASS]" + ansiReset
	case StatusWarn:
		return ansiYellow + "[WARN]" + ansiReset
	case StatusFail:
		return ansiRed + "[FAIL]" + ansiReset
	default:
		return ansiDim + "[SKIP]" + ansiReset
	}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	if max <= 1 {
		return s[:max]
	}
	return s[:max-1] + "…"
}
