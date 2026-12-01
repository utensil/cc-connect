package antigravity

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const agyUsageFixture = `{
  "status": "SUCCESS",
  "num_turns": 0,
  "command": {
    "name": "usage",
    "data": {
      "plan": "Google AI Ultra",
      "groups": [
        {"name": "Gemini", "buckets": [
          {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.75, "reset_time": "2026-12-01T14:00:44Z"},
          {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 1, "reset_time": "2026-12-08T09:00:44Z"}
        ]},
        {"name": "Third party", "buckets": [
          {"id": "3p-5h", "window": "5h", "remaining_fraction": 0.9998, "reset_time": "1970-01-01T00:00:00Z"},
          {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 0.5, "disabled": true}
        ]}
      ]
    }
  }
}`

func TestParseAgyUsage(t *testing.T) {
	report, err := parseAgyUsage([]byte(agyUsageFixture))
	if err != nil {
		t.Fatalf("parseAgyUsage: %v", err)
	}
	if report.Provider != "antigravity" {
		t.Fatalf("provider = %q", report.Provider)
	}
	if len(report.Buckets) != 2 {
		t.Fatalf("buckets = %d, want one per CLI group: %+v", len(report.Buckets), report.Buckets)
	}

	gemini := report.Buckets[0]
	if gemini.Name != "Gemini" || len(gemini.Windows) != 2 {
		t.Fatalf("gemini bucket = %+v, want both windows in one bucket", gemini)
	}
	if got := gemini.Windows[0].UsedPercent; got != 25 {
		t.Fatalf("5h used percent = %d, want 25 from remaining 0.75", got)
	}
	if got := gemini.Windows[0].WindowSeconds; got != 5*60*60 {
		t.Fatalf("5h window seconds = %d, want 18000", got)
	}
	// The weekly window is the one an Ultra plan is actually metered on; a
	// bucket-per-window shape made it invisible to the formatter.
	if got := gemini.Windows[1].WindowSeconds; got != 7*24*60*60 {
		t.Fatalf("weekly window seconds = %d, want 604800", got)
	}
	if got := gemini.Windows[1].UsedPercent; got != 0 {
		t.Fatalf("full quota used percent = %d, want 0", got)
	}
	if gemini.Windows[0].ResetAtUnix == 0 || gemini.Windows[0].ResetAfterSeconds <= 0 {
		t.Fatalf("reset not derived: %+v", gemini.Windows[0])
	}

	thirdParty := report.Buckets[1]
	if thirdParty.Name != "Third party" || thirdParty.Allowed {
		t.Fatalf("third-party bucket = %+v, want the disabled flag preserved", thirdParty)
	}
	// The 1970 reset means "no reset scheduled"; it must not become a huge negative age.
	if got := thirdParty.Windows[0].ResetAfterSeconds; got != 0 {
		t.Fatalf("epoch reset produced %d seconds", got)
	}
}

func TestParseAgyUsageAbsentFraction(t *testing.T) {
	report, err := parseAgyUsage([]byte(`{"status":"SUCCESS","command":{"data":{"groups":[{"name":"Gemini","buckets":[{"id":"gemini-5h","window":"5h"}]}]}}}`))
	if err != nil {
		t.Fatalf("parseAgyUsage: %v", err)
	}
	if got := report.Buckets[0].Windows[0].UsedPercent; got != 0 {
		t.Fatalf("absent remaining_fraction = %d%%, want 0 (unknown, not exhausted)", got)
	}
}

func TestParseAgyUsageErrors(t *testing.T) {
	if _, err := parseAgyUsage([]byte(`{"status":"ERROR","error":"/usage failed: not available with a Gemini API key"}`)); err == nil ||
		!strings.Contains(err.Error(), "Gemini API key") {
		t.Fatalf("expected the CLI's explanation, got %v", err)
	}
	if _, err := parseAgyUsage([]byte(`{"command":{"data":{"groups":[]}}}`)); err == nil {
		t.Fatal("an empty report must be an error rather than a blank card")
	}
	if _, err := parseAgyUsage([]byte(`not json`)); err == nil {
		t.Fatal("invalid JSON must be an error")
	}
}

func TestUsedPercentClamps(t *testing.T) {
	for in, want := range map[float64]int{-0.5: 100, 0: 100, 0.5: 50, 1: 0, 1.2: 0} {
		value := in
		if got := usedPercent(&value); got != want {
			t.Fatalf("usedPercent(%v) = %d, want %d", in, got, want)
		}
	}
	// An absent fraction means "the CLI did not quantify this", never "exhausted".
	if got := usedPercent(nil); got != 0 {
		t.Fatalf("usedPercent(nil) = %d, want 0", got)
	}
}

func TestWindowSeconds(t *testing.T) {
	for in, want := range map[string]int{"5h": 18000, "weekly": 604800, "3600s": 3600, "": 0, "odd": 0, "daily": 0} {
		if got := windowSeconds(in); got != want {
			t.Fatalf("windowSeconds(%q) = %d, want %d", in, got, want)
		}
	}
}

// fakeUsageAgy installs a binary that answers the usage probe (and nothing else)
// so the argv and the error path are pinned without the real CLI.
func fakeUsageAgy(t *testing.T, body string, exitCode int) string {
	t.Helper()
	dir := t.TempDir()
	argvFile := filepath.Join(dir, "argv.log")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" > " + argvFile + "\ncat <<'JSON'\n" + body + "\nJSON\nexit " + strconv.Itoa(exitCode) + "\n"
	if err := os.WriteFile(filepath.Join(dir, "agy"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return argvFile
}

func TestGetUsageRunsTheProbeAndParses(t *testing.T) {
	argvFile := fakeUsageAgy(t, agyUsageFixture, 0)
	a := &Agent{cmd: "agy", workDir: t.TempDir(), activeIdx: -1}

	report, err := a.GetUsage(context.Background())
	if err != nil {
		t.Fatalf("GetUsage: %v", err)
	}
	if len(report.Buckets) != 2 {
		t.Fatalf("buckets = %d, want one per CLI group", len(report.Buckets))
	}
	argv, err := os.ReadFile(argvFile)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(argv)); got != "-p /usage --output-format json" {
		t.Fatalf("usage argv = %q", got)
	}
}

func TestGetUsageSurfacesCliFailure(t *testing.T) {
	// The real CLI explains a GEMINI_API_KEY limitation on stderr and exits 2.
	dir := t.TempDir()
	script := "#!/bin/sh\necho '{\"status\":\"ERROR\"}'\n" +
		"echo '/usage failed: not available with a Gemini API key; see https://aistudio.google.com/usage' >&2\necho 'second stderr line' >&2\nexit 2\n"
	if err := os.WriteFile(filepath.Join(dir, "agy"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	a := &Agent{cmd: "agy", workDir: t.TempDir(), activeIdx: -1}

	_, err := a.GetUsage(context.Background())
	if err == nil || !strings.Contains(err.Error(), "usage probe failed") {
		t.Fatalf("want a probe failure, got %v", err)
	}
	if !strings.Contains(err.Error(), "not available with a Gemini API key") {
		t.Fatalf("the CLI's explanation must survive, got %v", err)
	}
	if strings.Contains(err.Error(), "second stderr line") {
		t.Fatalf("only the first stderr line belongs in the reply, got %v", err)
	}
}

// The reply footer probes usage with a 1.5s deadline every 30s. A real probe needs
// seconds, so short callers must get a cache hit or an immediate error, never a
// doomed process spawn.
func TestGetUsageDoesNotSpawnForShortDeadlines(t *testing.T) {
	argvFile := fakeUsageAgy(t, agyUsageFixture, 0)
	a := &Agent{cmd: "agy", workDir: t.TempDir(), activeIdx: -1}

	shortCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if _, err := a.GetUsage(shortCtx); err == nil {
		t.Fatal("a 1.5s budget must not be spent spawning the CLI")
	}
	if _, err := os.Stat(argvFile); err == nil {
		t.Fatal("the CLI must not have been spawned for a short-deadline caller")
	}

	// After a successful probe the footer is served from the cache.
	if _, err := a.GetUsage(context.Background()); err != nil {
		t.Fatalf("full-budget probe: %v", err)
	}
	if report, err := a.GetUsage(shortCtx); err != nil || report == nil {
		t.Fatalf("cached report must satisfy a short-deadline caller, got %v / %v", report, err)
	}
}
