package antigravity

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

// fakeAgy installs an executable that answers `models` and `--version` so the
// discovery and transport-selection paths run without the real CLI.
func fakeAgy(t *testing.T, version, modelsJSON, modelsText string) string {
	t.Helper()
	dir := t.TempDir()
	script := `#!/bin/sh
case "$1" in
  --version) echo ` + version + ` ;;
  models)
    case "$2" in
      --output-format) echo '` + modelsJSON + `' ;;
      *) echo "` + modelsText + `" ;;
    esac ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "agy"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return dir
}

func TestParseAgyModelJSON(t *testing.T) {
	t.Run("array", func(t *testing.T) {
		got := parseAgyModelJSON([]byte(`[{"slug":"gemini-4-neon","displayName":"Gemini 4 Neon"},
			{"modelId":"gemini-4-carbon"},{"slug":"gemini-4-neon"},{"id":""}]`))
		if len(got) != 2 || got[0].Name != "gemini-4-neon" || got[0].Desc != "Gemini 4 Neon" {
			t.Fatalf("parseAgyModelJSON = %+v, want two deduped slugs", got)
		}
	})

	t.Run("wrapped and junk", func(t *testing.T) {
		if got := parseAgyModelJSON([]byte(`{"models":[{"slug":"gemini-4-hydrogen"}]}`)); len(got) != 1 || got[0].Name != "gemini-4-hydrogen" {
			t.Fatalf("wrapped = %+v", got)
		}
		for _, data := range []string{`not json`, ``, `{"unexpected":true}`} {
			if got := parseAgyModelJSON([]byte(data)); got != nil {
				t.Fatalf("parseAgyModelJSON(%q) = %v, want nil", data, got)
			}
		}
	})
}

func TestParseAgyModelListing(t *testing.T) {
	out := "gemini-4-neon          Gemini 4 Neon (High)\n" +
		"gemini-4-carbon        Gemini 4 Carbon (Medium)\n" +
		"Available models:\n" +
		"gemini-4-neon          duplicate\n" +
		"\n"
	got := parseAgyModelListing(out)
	if len(got) != 2 {
		t.Fatalf("parseAgyModelListing = %+v, want two slugs", got)
	}
	if got[0].Name != "gemini-4-neon" || got[0].Desc != "Gemini 4 Neon (High)" {
		t.Fatalf("first = %+v", got[0])
	}
	if got[1].Name != "gemini-4-carbon" {
		t.Fatalf("second = %+v", got[1])
	}
}

func TestAvailableModels_DiscoversFromTheCLI(t *testing.T) {
	fakeAgy(t, "1.5.14", `[{"slug":"gemini-4-neon","displayName":"Gemini 4 Neon"}]`, "ignored")
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")

	a := &Agent{cmd: "agy", workDir: t.TempDir()}
	got := a.AvailableModels(context.Background())
	if len(got) != 1 || got[0].Name != "gemini-4-neon" {
		t.Fatalf("AvailableModels() = %+v, want the CLI catalog", got)
	}
}

func TestAvailableModels_FallsBackToTheStaticCatalogue(t *testing.T) {
	// A binary that answers nothing: discovery fails, so the static catalogue
	// answers and the failure is not cached.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "agy"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")

	a := &Agent{cmd: "agy", workDir: t.TempDir()}
	got := a.AvailableModels(context.Background())
	if len(got) == 0 {
		t.Fatal("AvailableModels() = empty, want the static catalogue")
	}
	if len(a.discoveredModels) != 0 {
		t.Fatalf("failed discovery was cached: %+v", a.discoveredModels)
	}
}

func TestAvailableModels_PrefersConfiguredProviders(t *testing.T) {
	a := &Agent{providers: []core.ProviderConfig{{Name: "google", Models: []core.ModelOption{{Name: "provider-model"}}}}, activeIdx: 0}
	got := a.AvailableModels(context.Background())
	if len(got) != 1 || got[0].Name != "provider-model" {
		t.Fatalf("AvailableModels() = %+v, want the configured provider catalogue", got)
	}
}

func TestEffectiveSessionModel(t *testing.T) {
	cases := []struct {
		name                       string
		configured, provider, over string
		want                       string
	}{
		{"override wins", "configured", "provider", "gemini-4-neon", "gemini-4-neon"},
		{"provider next", "configured", "provider", "", "provider"},
		{"configured last", "configured", "", "", "configured"},
		{"blank override ignored", "configured", "", "  ", "configured"},
	}
	for _, c := range cases {
		if got := effectiveSessionModel(c.configured, c.provider, c.over); got != c.want {
			t.Fatalf("%s: effectiveSessionModel(%q,%q,%q) = %q, want %q",
				c.name, c.configured, c.provider, c.over, got, c.want)
		}
	}
}

func TestReasoningEffortSwitcher(t *testing.T) {
	a := &Agent{}
	a.SetReasoningEffort(" XHigh ")
	if got := a.GetReasoningEffort(); got != "xhigh" {
		t.Fatalf("GetReasoningEffort() = %q, want xhigh", got)
	}
	got := a.AvailableReasoningEfforts()
	want := []string{"low", "medium", "high", "xhigh"}
	if len(got) != len(want) {
		t.Fatalf("AvailableReasoningEfforts() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("AvailableReasoningEfforts() = %v, want %v", got, want)
		}
	}
	if !a.PreservesSessionOnReasoningEffortChange() {
		t.Fatal("agy resumes by conversation id, so a session must be preserved")
	}
}

var (
	_ core.SessionModelStarter     = (*Agent)(nil)
	_ core.SessionRuntimeStarter   = (*Agent)(nil)
	_ core.ReasoningEffortSwitcher = (*Agent)(nil)
)

func TestCatalogCacheIsInvalidatedByProviderOrWorkDirChange(t *testing.T) {
	fakeAgy(t, "1.5.14", `[{"slug":"gemini-4-neon"}]`, "ignored")
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")

	a := &Agent{cmd: "agy", workDir: t.TempDir(), activeIdx: -1}
	if got := a.AvailableModels(context.Background()); len(got) != 1 {
		t.Fatalf("first discovery = %+v", got)
	}
	if len(a.discoveredModels) != 1 {
		t.Fatal("a successful CLI probe must be cached")
	}

	a.SetWorkDir(t.TempDir())
	if len(a.discoveredModels) != 0 {
		t.Fatal("a work-dir change must drop the cached catalogue")
	}
	_ = a.AvailableModels(context.Background())
	a.SetProviders([]core.ProviderConfig{{Name: "p"}})
	if len(a.discoveredModels) != 0 {
		t.Fatal("a provider change must drop the cached catalogue")
	}
	_ = a.AvailableModels(context.Background())
	a.SetActiveProvider("")
	if len(a.discoveredModels) != 0 {
		t.Fatal("a provider clear must drop the cached catalogue")
	}
}

func TestNormalizeEffort(t *testing.T) {
	cases := map[string]string{
		"":         "",
		" HIGH ":   "high",
		"xhigh":    "xhigh",
		"max":      "xhigh", // agy refuses max on every model
		"extra":    "xhigh",
		"minimal":  "low",
		"nonsense": "",
	}
	for in, want := range cases {
		if got := normalizeEffort(in); got != want {
			t.Fatalf("normalizeEffort(%q) = %q, want %q", in, got, want)
		}
	}
	if got := normalizeEffort(nil); got != "" {
		t.Fatalf("normalizeEffort(nil) = %q, want empty", got)
	}
}

func TestHeadlessArgsCarryModelAndEffort(t *testing.T) {
	as := &antigravitySession{model: "gemini-4-neon", effort: "xhigh", mode: "yolo"}
	args := as.buildAntigravityArgs("", false, as.mode, "", "hello")
	want := map[string]string{"--model": "gemini-4-neon", "--effort": "xhigh"}
	for flag, value := range want {
		found := false
		for i := 0; i < len(args)-1; i++ {
			if args[i] == flag && args[i+1] == value {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("headless args %v missing %s %s", args, flag, value)
		}
	}
	if last := args[len(args)-2]; last != "-p" {
		t.Fatalf("prompt flag moved: %v", args)
	}
}
