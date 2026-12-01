package gemini

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

// fakeCLI writes an executable named name into a temp dir, prepends that dir to
// PATH, and returns the dir. `gemini models -o json` answers with catalogJSON so
// the discovery path can be exercised without the real Gemini CLI.
func fakeCLI(t *testing.T, name, catalogJSON string) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\ncase \"$1\" in\n  models) echo '" + catalogJSON + "' ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// stubInner records what the wrapper forwards to the transport.
type stubInner struct {
	stubAgent
	model     string
	mode      string
	workDir   string
	sessionEn []string
	modes     []core.PermissionModeInfo
	models    []core.ModelOption
	startWith struct{ sessionID, model string }
}

func (s *stubInner) StartSession(context.Context, string) (core.AgentSession, error) {
	return &stubAgentSession{}, nil
}

func (s *stubInner) StartSessionWithModel(_ context.Context, sessionID, model string) (core.AgentSession, error) {
	s.startWith.sessionID, s.startWith.model = sessionID, model
	return &stubAgentSession{}, nil
}

func (s *stubInner) SetModel(model string)                              { s.model = model }
func (s *stubInner) GetModel() string                                   { return s.model }
func (s *stubInner) AvailableModels(context.Context) []core.ModelOption { return s.models }
func (s *stubInner) SetMode(mode string)                                { s.mode = mode }
func (s *stubInner) GetMode() string                                    { return s.mode }
func (s *stubInner) PermissionModes() []core.PermissionModeInfo         { return s.modes }
func (s *stubInner) SetWorkDir(dir string)                              { s.workDir = dir }
func (s *stubInner) GetWorkDir() string                                 { return s.workDir }
func (s *stubInner) SetSessionEnv(env []string)                         { s.sessionEn = env }

type stubAgent struct{}

func (s *stubAgent) Name() string { return "stub" }
func (s *stubAgent) StartSession(context.Context, string) (core.AgentSession, error) {
	return &stubAgentSession{}, nil
}
func (s *stubAgent) ListSessions(context.Context) ([]core.AgentSessionInfo, error) { return nil, nil }
func (s *stubAgent) Stop() error                                                   { return nil }

type stubAgentSession struct{}

func (s *stubAgentSession) Send(string, []core.ImageAttachment, []core.FileAttachment) error {
	return nil
}
func (s *stubAgentSession) RespondPermission(string, core.PermissionResult) error { return nil }
func (s *stubAgentSession) Events() <-chan core.Event                             { return nil }
func (s *stubAgentSession) CurrentSessionID() string                              { return "" }
func (s *stubAgentSession) Alive() bool                                           { return true }
func (s *stubAgentSession) Close() error                                          { return nil }

func newTestACPWrapper(t *testing.T, opts map[string]any) (*acpAgent, *stubInner) {
	t.Helper()
	fakeCLI(t, "gemini", `[{"modelId":"gemini-from-fake-cli","displayName":"Fake Gem"}]`)
	base := map[string]any{"work_dir": t.TempDir()}
	for k, v := range opts {
		base[k] = v
	}
	a, err := New(base)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ga, ok := a.(*Agent)
	if !ok {
		t.Fatalf("New() = %T, want headless *Agent", a)
	}
	inner := &stubInner{}
	return &acpAgent{Agent: ga, inner: inner}, inner
}

func TestNew_RejectsUnknownBackend(t *testing.T) {
	fakeCLI(t, "gemini", "[]")
	// The backend is validated before the binary lookup, so a bad value reports
	// itself even on a host without the real CLI.
	if _, err := New(map[string]any{"work_dir": t.TempDir(), "cmd": "gemini-definitely-missing", "backend": "grpc"}); err == nil {
		t.Fatal("New() = nil error for an unknown backend")
	}
}

func TestNew_ACPBackendWrapsGeminiAgent(t *testing.T) {
	fakeCLI(t, "gemini", `[{"modelId":"gemini-from-fake-cli","displayName":"Fake Gem"}]`)

	a, err := New(map[string]any{"work_dir": t.TempDir(), "backend": "acp", "mode": "auto_edit", "model": "gemini-4-neon"})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	wrapped, ok := a.(*acpAgent)
	if !ok {
		t.Fatalf("New() = %T, want the acp backend", a)
	}
	// Name drives session tagging and /agent, so it must stay "gemini".
	if got := wrapped.Name(); got != "gemini" {
		t.Fatalf("Name() = %q, want gemini", got)
	}
	// The configured model must reach the transport, otherwise model = "..." is
	// silently ignored while /model displays it.
	if got := wrapped.GetModel(); got != "gemini-4-neon" {
		t.Fatalf("GetModel() = %q, want the configured model to be pushed into the transport", got)
	}
	// The transport is spawned with --acp and the ACP spelling of the mode.
	opts := acpTransportOptions(wrapped.Agent)
	if args, _ := opts["args"].([]string); !contains(args, "--acp") {
		t.Fatalf("transport args = %v, want --acp", opts["args"])
	}
	if opts["mode"] != "autoEdit" {
		t.Fatalf("transport mode = %v, want the ACP id autoEdit", opts["mode"])
	}
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func TestACPBackend_HeadlessUnchangedByDefault(t *testing.T) {
	fakeCLI(t, "gemini", "[]")

	a, err := New(map[string]any{"work_dir": t.TempDir(), "model": "gemini-3.1-pro-preview"})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, ok := a.(*acpAgent); ok {
		t.Fatal("New() without backend selected acp; headless must stay the default")
	}
	if got := a.(core.ModelSwitcher).GetModel(); got != "gemini-3.1-pro-preview" {
		t.Fatalf("GetModel() = %q", got)
	}
}

func TestACPWrapper_ForwardsToTheTransport(t *testing.T) {
	w, inner := newTestACPWrapper(t, map[string]any{"model": "configured-model"})

	if got := w.GetModel(); got != "configured-model" {
		t.Fatalf("GetModel() = %q, want the configured model", got)
	}
	w.SetModel("gemini-4-neon")
	if inner.model != "gemini-4-neon" {
		t.Fatalf("transport model = %q, want the forwarded choice", inner.model)
	}
	if _, err := w.StartSessionWithModel(context.Background(), "sess-1", "gemini-4-neon"); err != nil {
		t.Fatalf("StartSessionWithModel() error = %v", err)
	}
	if inner.startWith.sessionID != "sess-1" || inner.startWith.model != "gemini-4-neon" {
		t.Fatalf("transport StartSessionWithModel = %+v, want the wrapper to delegate", inner.startWith)
	}

	w.SetMode("autoEdit") // the ACP picker's spelling
	if got := inner.mode; got != "autoEdit" {
		t.Fatalf("transport mode = %q, want autoEdit forwarded", got)
	}
	if got := w.GetMode(); got != "auto_edit" {
		t.Fatalf("GetMode() = %q, want the config spelling auto_edit", got)
	}
	w.SetMode("yolo")
	if inner.mode != "yolo" {
		t.Fatalf("transport mode = %q, want yolo", inner.mode)
	}

	otherDir := t.TempDir()
	w.SetWorkDir(otherDir)
	if inner.workDir != otherDir {
		t.Fatalf("transport work dir = %q, want the forwarded path", inner.workDir)
	}
	w.SetSessionEnv([]string{"A=B"})
	if len(inner.sessionEn) != 1 || inner.sessionEn[0] != "A=B" {
		t.Fatalf("transport session env = %v", inner.sessionEn)
	}

	// No handshake yet, so the transport advertises nothing; the wrapper falls
	// back to the CLI-reported catalog and Gemini's approval modes.
	if models := w.AvailableModels(context.Background()); len(models) != 1 || models[0].Name != "gemini-from-fake-cli" {
		t.Fatalf("AvailableModels() = %v, want the CLI catalog fallback", models)
	}
	if modes := w.PermissionModes(); len(modes) != 4 {
		t.Fatalf("PermissionModes() = %v, want the four approval modes", modes)
	}

	opts := w.WorkspaceAgentOptions()
	if opts["backend"] != "acp" {
		t.Fatalf("WorkspaceAgentOptions()[backend] = %v, want acp", opts["backend"])
	}
}

func TestACPWrapper_PrefersTransportCatalogOnceAdvertised(t *testing.T) {
	w, inner := newTestACPWrapper(t, nil)
	inner.models = []core.ModelOption{{Name: "gemini-from-handshake"}}
	inner.modes = []core.PermissionModeInfo{{Key: "autoEdit", Name: "Auto Edit"}}

	models := w.AvailableModels(context.Background())
	if len(models) != 1 || models[0].Name != "gemini-from-handshake" {
		t.Fatalf("AvailableModels() = %v, want the handshake catalog", models)
	}
	if modes := w.PermissionModes(); len(modes) != 1 || modes[0].Key != "autoEdit" {
		t.Fatalf("PermissionModes() = %v, want the handshake modes", modes)
	}
	if strings.TrimSpace(w.inner.(*stubInner).GetWorkDir()) != "" {
		t.Fatal("work dir should not be set until the user switches it")
	}
}
