package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// agyUsageTimeout is a safety net for callers without a deadline; the engine's
// /usage already caps the call at 10s. A warm `agy -p /usage` measured 2-6s on
// this host, so the internal cap must not be tighter than the caller's.
const (
	agyUsageTimeout = 15 * time.Second
	// agyUsageMinBudget is the smallest caller deadline worth spawning agy for.
	// The reply footer probes usage with a 1.5s deadline; spawning a 200MB CLI for
	// that would churn a process per reply, so short callers only get a cache hit.
	agyUsageMinBudget = 4 * time.Second
	agyUsageCacheTTL  = 60 * time.Second
)

// GetUsage answers `/usage` from Antigravity's own quota report
// (`agy -p /usage --output-format json`). Unlike token counters this reports plan
// windows, which is how a Pro/Ultra subscription is actually metered.
//
// It is unavailable when agy authenticates with GEMINI_API_KEY (the CLI exits 2
// with an explanation pointing at AI Studio); that message is surfaced verbatim.
func (a *Agent) GetUsage(ctx context.Context) (*core.UsageReport, error) {
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < agyUsageMinBudget {
		if report := a.cachedUsageReport(); report != nil {
			return report, nil
		}
		return nil, fmt.Errorf("agy usage probe needs at least %s", agyUsageMinBudget)
	}

	a.mu.RLock()
	cmdName := a.cmd
	extraArgs := append([]string{}, a.cliExtraArgs...)
	workDir := a.workDir
	extraEnv := append([]string(nil), a.configEnv...)
	extraEnv = append(extraEnv, a.providerEnvLocked()...)
	extraEnv = append(extraEnv, a.sessionEnv...)
	a.mu.RUnlock()

	ctx, cancel := context.WithTimeout(ctx, agyUsageTimeout)
	defer cancel()

	args := append(append([]string{}, extraArgs...), "-p", "/usage", "--output-format", "json")
	cmd := exec.CommandContext(ctx, cmdName, args...)
	cmd.Dir = workDir
	cmd.Env = core.MergeEnv(os.Environ(), extraEnv)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("agy usage probe failed: %s", firstLine(agyStderr(err, out)))
	}
	report, err := parseAgyUsage(out)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.usageReport = report
	a.usageFetchedAt = time.Now()
	a.mu.Unlock()
	return report, nil
}

// cachedUsageReport returns the last successful report while it is fresh. The
// reply footer (1.5s deadline) relies on it so a chatty channel does not spawn a
// doomed agy probe per reply.
func (a *Agent) cachedUsageReport() *core.UsageReport {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.usageReport == nil || time.Since(a.usageFetchedAt) > agyUsageCacheTTL {
		return nil
	}
	return a.usageReport
}

// agyStderr prefers the CLI's stderr, which is where it explains an
// authentication or API-key limitation, over the bare exit status.
func agyStderr(err error, stdout []byte) string {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if msg := strings.TrimSpace(string(exitErr.Stderr)); msg != "" {
			return msg
		}
	}
	if msg := strings.TrimSpace(string(stdout)); msg != "" {
		return msg
	}
	return err.Error()
}

func firstLine(text string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
	return strings.TrimSpace(line)
}

// agyUsagePayload mirrors the print-mode /usage result.
type agyUsagePayload struct {
	Status  string `json:"status"`
	Error   string `json:"error"`
	Command struct {
		Name string `json:"name"`
		Data struct {
			Plan   string `json:"plan"`
			Groups []struct {
				Name    string `json:"name"`
				Buckets []struct {
					ID                string   `json:"id"`
					Window            string   `json:"window"`
					RemainingFraction *float64 `json:"remaining_fraction"`
					ResetTime         string   `json:"reset_time"`
					Disabled          bool     `json:"disabled"`
				} `json:"buckets"`
			} `json:"groups"`
		} `json:"data"`
	} `json:"command"`
}

// parseAgyUsage converts the CLI payload into the neutral report. Unknown window
// labels are kept with a zero duration rather than dropped, so a new plan bucket
// still shows up (without a length).
func parseAgyUsage(data []byte) (*core.UsageReport, error) {
	var payload agyUsagePayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("parse agy usage: %w", err)
	}
	if status := strings.ToUpper(strings.TrimSpace(payload.Status)); status != "" && status != "SUCCESS" {
		msg := strings.TrimSpace(payload.Error)
		if msg == "" {
			msg = "status " + payload.Status
		}
		return nil, fmt.Errorf("agy usage unavailable: %s", msg)
	}

	now := time.Now()
	report := &core.UsageReport{Provider: "antigravity", Plan: strings.TrimSpace(payload.Command.Data.Plan)}
	// One UsageBucket per CLI group, one window per CLI bucket: the engine renders
	// the first bucket's first two windows, so a bucket-per-CLI-bucket shape hid
	// the weekly window (the one an Ultra plan is metered on) and every
	// third-party group.
	for _, group := range payload.Command.Data.Groups {
		bucket := core.UsageBucket{Name: strings.TrimSpace(group.Name), Allowed: true}
		for _, cliBucket := range group.Buckets {
			if strings.TrimSpace(cliBucket.ID) == "" {
				continue
			}
			window := core.UsageWindow{
				Name:          windowName(cliBucket.Window),
				WindowSeconds: windowSeconds(cliBucket.Window),
				UsedPercent:   usedPercent(cliBucket.RemainingFraction),
			}
			if reset, err := time.Parse(time.RFC3339, strings.TrimSpace(cliBucket.ResetTime)); err == nil {
				window.ResetAtUnix = reset.Unix()
				if after := int(reset.Sub(now).Seconds()); after > 0 {
					window.ResetAfterSeconds = after
				}
			}
			if cliBucket.Disabled {
				bucket.Allowed = false
			}
			bucket.Windows = append(bucket.Windows, window)
		}
		if len(bucket.Windows) == 0 {
			continue
		}
		if bucket.Name == "" {
			bucket.Name = "antigravity"
		}
		report.Buckets = append(report.Buckets, bucket)
	}
	if len(report.Buckets) == 0 {
		return nil, fmt.Errorf("agy usage report is empty")
	}
	return report, nil
}

// usedPercent turns agy's remaining fraction into the used percentage the
// formatter renders, clamped so a plan overshoot still displays sanely.
func usedPercent(remaining *float64) int {
	if remaining == nil {
		// A bucket the CLI did not quantify must not look exhausted.
		return 0
	}
	value := *remaining
	if value < 0 {
		value = 0
	}
	used := int(math.Round((1 - value) * 100))
	if used < 0 {
		used = 0
	}
	if used > 100 {
		used = 100
	}
	return used
}

func windowName(window string) string {
	return strings.ToLower(strings.TrimSpace(window))
}

func windowSeconds(window string) int {
	// Only the labels agy actually emits are mapped; anything else falls through to
	// a plain seconds suffix, and an unknown label renders without a duration
	// (a zero WindowSeconds) rather than guessing a window length.
	switch value := strings.ToLower(strings.TrimSpace(window)); {
	case value == "5h":
		return 5 * 60 * 60
	case value == "weekly":
		return 7 * 24 * 60 * 60
	case strings.HasSuffix(value, "s"):
		if seconds, err := strconv.Atoi(strings.TrimSuffix(value, "s")); err == nil && seconds > 0 {
			return seconds
		}
	}
	return 0
}

var _ core.UsageReporter = (*Agent)(nil)
