package gemini

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestConfiguredModels_BoundaryConditions(t *testing.T) {
	a := &Agent{
		providers: []core.ProviderConfig{
			{Models: []core.ModelOption{{Name: "first"}}},
			{Models: []core.ModelOption{{Name: "second"}}},
		},
	}

	tests := []struct {
		name      string
		activeIdx int
		wantNil   bool
		wantName  string
	}{
		{name: "negative index", activeIdx: -1, wantNil: true},
		{name: "out of range", activeIdx: 2, wantNil: true},
		{name: "valid index", activeIdx: 1, wantName: "second"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a.activeIdx = tt.activeIdx
			got := a.configuredModels()
			if tt.wantNil {
				if got != nil {
					t.Fatalf("configuredModels() = %v, want nil", got)
				}
				return
			}
			if len(got) != 1 || got[0].Name != tt.wantName {
				t.Fatalf("configuredModels() = %v, want %q", got, tt.wantName)
			}
		})
	}
}

func TestGetModel_PrefersActiveProviderModel(t *testing.T) {
	a := &Agent{
		model: "gemini-2.5-flash",
		providers: []core.ProviderConfig{
			{Name: "google", Model: "gemini-2.5-pro"},
		},
		activeIdx: 0,
	}

	if got := a.GetModel(); got != "gemini-2.5-pro" {
		t.Fatalf("GetModel() = %q, want gemini-2.5-pro", got)
	}
}

func TestParseModelCatalog(t *testing.T) {
	t.Run("array of records", func(t *testing.T) {
		data := []byte(`[
			{"modelId":"gemini-3.1-pro-preview","displayName":"Gemini 3.1 Pro Preview"},
			{"id":"gemini-3.5-flash"},
			{"name":"gemini-3.1-pro-preview","displayName":"duplicate"},
			{"modelId":""}
		]`)
		got := parseModelCatalog(data)
		if len(got) != 2 {
			t.Fatalf("parseModelCatalog() = %v, want 2 models", got)
		}
		if got[0].Name != "gemini-3.1-pro-preview" || got[0].Desc != "Gemini 3.1 Pro Preview" {
			t.Fatalf("first model = %+v", got[0])
		}
		if got[1].Name != "gemini-3.5-flash" || got[1].Desc != "" {
			t.Fatalf("second model = %+v", got[1])
		}
	})

	t.Run("unexpected shape yields nil so the caller can fall back", func(t *testing.T) {
		for _, data := range []string{`{"models":[{"modelId":"x"}]}`, `not json`, ``} {
			if got := parseModelCatalog([]byte(data)); got != nil {
				t.Fatalf("parseModelCatalog(%q) = %v, want nil", data, got)
			}
		}
	})
}

func TestAvailableModels_PrefersConfiguredThenDiscoveredCatalog(t *testing.T) {
	discovered := []core.ModelOption{{Name: "gemini-from-cli"}}

	a := &Agent{discoveredModels: discovered}
	got := a.AvailableModels(context.Background())
	if len(got) != 1 || got[0].Name != "gemini-from-cli" {
		t.Fatalf("AvailableModels() = %v, want the discovered catalog", got)
	}

	a.providers = []core.ProviderConfig{{Name: "google", Models: []core.ModelOption{{Name: "gemini-from-provider"}}}}
	a.activeIdx = 0
	got = a.AvailableModels(context.Background())
	if len(got) != 1 || got[0].Name != "gemini-from-provider" {
		t.Fatalf("AvailableModels() = %v, want the configured provider catalog to win", got)
	}
}

func TestAvailableModels_FallsBackToStaticCatalogWhenDiscoveryFails(t *testing.T) {
	// No GEMINI_API_KEY in the environment and an unresolvable binary, so both
	// discovery paths fail and the static catalog answers.
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")
	a := &Agent{cmd: "gemini-does-not-exist-for-tests"}

	got := a.AvailableModels(context.Background())
	if len(got) == 0 {
		t.Fatal("AvailableModels() is empty, want the static fallback catalog")
	}
	if len(a.discoveredModels) != 0 {
		t.Fatalf("a failed discovery was cached: %v", a.discoveredModels)
	}
}

// fakeGeminiCLI installs an executable that answers `models -o json` so the
// discovery path (argv + stdout parsing + exit status) is exercised without the
// real CLI.
func fakeGeminiCLI(t *testing.T, body string, exitCode int) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"$PWD/argv.log\"\n" +
		"if [ \"$1\" = models ]; then cat <<'JSON'\n" + body + "\nJSON\nfi\nexit " + itoa(exitCode) + "\n"
	if err := os.WriteFile(filepath.Join(dir, "gemini"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	return "1"
}

func TestAvailableModels_DiscoversFromTheCLI(t *testing.T) {
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")
	workDir := t.TempDir()
	fakeGeminiCLI(t, `[{"modelId":"gemini-from-cli","displayName":"From CLI"}]`, 0)

	a := &Agent{cmd: "gemini", workDir: workDir}
	got := a.AvailableModels(context.Background())
	if len(got) != 1 || got[0].Name != "gemini-from-cli" || got[0].Desc != "From CLI" {
		t.Fatalf("AvailableModels() = %v, want the CLI catalog", got)
	}

	argv, err := os.ReadFile(filepath.Join(workDir, "argv.log"))
	if err != nil {
		t.Fatalf("argv log: %v", err)
	}
	if got := strings.TrimSpace(string(argv)); got != "models -o json" {
		t.Fatalf("discovery argv = %q, want %q", got, "models -o json")
	}
}

func TestAvailableModels_CommandFailureIsNotCached(t *testing.T) {
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")
	fakeGeminiCLI(t, `[]`, 1)

	a := &Agent{cmd: "gemini", workDir: t.TempDir()}
	got := a.AvailableModels(context.Background())
	if len(got) == 0 {
		t.Fatal("AvailableModels() is empty, want the static fallback")
	}
	if len(a.discoveredModels) != 0 {
		t.Fatalf("a non-zero exit was cached as a catalog: %v", a.discoveredModels)
	}
}

func TestGetSessionHistory(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	workDir := filepath.Join(t.TempDir(), "proj")
	chatsDir := filepath.Join(home, ".gemini", "tmp", slugify("proj"), "chats")
	if err := os.MkdirAll(chatsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := `{"sessionId":"sid-1","kind":"main","messages":[
		{"type":"user","content":"first question"},
		{"type":"gemini","content":[{"text":"first answer"}]},
		{"type":"info","content":"ignored"}
	]}`
	if err := os.WriteFile(filepath.Join(chatsDir, "session-1.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}

	// A subagent record can carry the same sessionId; ReadDir is filename-sorted,
	// so a dropped filter would return this one first.
	subagent := `{"sessionId":"sid-1","kind":"subagent","messages":[
		{"type":"user","content":"subagent question"},
		{"type":"gemini","content":"subagent answer"}
	]}`
	if err := os.WriteFile(filepath.Join(chatsDir, "session-0-subagent.json"), []byte(subagent), 0o644); err != nil {
		t.Fatal(err)
	}

	a := &Agent{workDir: workDir}
	history, err := a.GetSessionHistory(context.Background(), "sid-1", 0)
	if err != nil {
		t.Fatalf("GetSessionHistory() error = %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("history = %+v, want 2 entries", history)
	}
	if history[0].Role != "user" || history[0].Content != "first question" {
		t.Fatalf("history[0] = %+v", history[0])
	}
	if history[1].Role != "assistant" || history[1].Content != "first answer" {
		t.Fatalf("history[1] = %+v", history[1])
	}

	tail, err := a.GetSessionHistory(context.Background(), "sid-1", 1)
	if err != nil {
		t.Fatalf("GetSessionHistory(limit=1) error = %v", err)
	}
	if len(tail) != 1 || tail[0].Content != "first answer" {
		t.Fatalf("limit=1 history = %+v, want only the last entry", tail)
	}

	if _, err := a.GetSessionHistory(context.Background(), "missing", 0); err == nil {
		t.Fatal("GetSessionHistory() = nil error for an unknown session")
	}
}

func TestWorkspaceAgentOptions(t *testing.T) {
	a := &Agent{
		workDir:      "/tmp/proj",
		model:        "gemini-3.1-pro-preview",
		mode:         "yolo",
		cmd:          "gemini",
		cliExtraArgs: []string{"--debug"},
		configEnv:    []string{"GOOGLE_CLOUD_PROJECT=demo"},
		timeout:      5 * time.Minute,
	}

	opts := a.WorkspaceAgentOptions()
	if opts["model"] != "gemini-3.1-pro-preview" || opts["mode"] != "yolo" {
		t.Fatalf("opts = %v, want model and mode preserved", opts)
	}
	if opts["cmd"] != "gemini --debug" {
		t.Fatalf("cmd = %v, want the binary plus extra args", opts["cmd"])
	}
	if opts["timeout_mins"] != int64(5) {
		t.Fatalf("timeout_mins = %v, want 5", opts["timeout_mins"])
	}
	env, ok := opts["env"].(map[string]string)
	if !ok || env["GOOGLE_CLOUD_PROJECT"] != "demo" {
		t.Fatalf("env = %v, want the configured project", opts["env"])
	}
}
