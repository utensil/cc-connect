package gemini

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

// fakeGeminiBinary satisfies New's LookPath check without installing the CLI.
func fakeGeminiBinary(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "gemini"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func sessionModel(t *testing.T, s core.AgentSession) string {
	t.Helper()
	gs, ok := s.(*geminiSession)
	if !ok {
		t.Fatalf("session = %T, want *geminiSession", s)
	}
	return gs.model
}

// A session-scoped model choice must win over the configured model and over the
// active provider's model; otherwise /agent <type> <model> and /model report
// success while the CLI keeps running something else.
func TestStartSessionWithModel_OutranksConfiguredAndProviderModel(t *testing.T) {
	fakeGeminiBinary(t)

	a, err := New(map[string]any{"work_dir": t.TempDir(), "model": "configured-model"})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ga := a.(*Agent)

	ctx := context.Background()
	base, err := ga.StartSession(ctx, "")
	if err != nil {
		t.Fatalf("StartSession() error = %v", err)
	}
	defer base.Close()
	if got := sessionModel(t, base); got != "configured-model" {
		t.Fatalf("configured session model = %q, want configured-model", got)
	}

	override, err := ga.StartSessionWithModel(ctx, "", "gemini-4-neon")
	if err != nil {
		t.Fatalf("StartSessionWithModel() error = %v", err)
	}
	defer override.Close()
	if got := sessionModel(t, override); got != "gemini-4-neon" {
		t.Fatalf("override session model = %q, want gemini-4-neon", got)
	}

	// An active provider model outranks the configured model for plain starts,
	// but never an explicit per-session choice.
	ga.SetProviders([]core.ProviderConfig{{Name: "vertex", Model: "provider-model"}})
	if !ga.SetActiveProvider("vertex") {
		t.Fatal("SetActiveProvider(vertex) = false")
	}
	providerSession, err := ga.StartSession(ctx, "")
	if err != nil {
		t.Fatalf("StartSession() error = %v", err)
	}
	defer providerSession.Close()
	if got := sessionModel(t, providerSession); got != "provider-model" {
		t.Fatalf("provider session model = %q, want provider-model", got)
	}

	withOverride, err := ga.StartSessionWithModel(ctx, "", "gemini-4-neon")
	if err != nil {
		t.Fatalf("StartSessionWithModel() error = %v", err)
	}
	defer withOverride.Close()
	if got := sessionModel(t, withOverride); got != "gemini-4-neon" {
		t.Fatalf("override with provider model = %q, want gemini-4-neon", got)
	}
}

// An empty override must behave exactly like StartSession.
func TestStartSessionWithModel_EmptyOverrideKeepsConfiguredModel(t *testing.T) {
	fakeGeminiBinary(t)
	a, err := New(map[string]any{"work_dir": t.TempDir(), "model": "configured-model"})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	s, err := a.(*Agent).StartSessionWithModel(context.Background(), "", "  ")
	if err != nil {
		t.Fatalf("StartSessionWithModel() error = %v", err)
	}
	defer s.Close()
	if got := sessionModel(t, s); got != "configured-model" {
		t.Fatalf("session model = %q, want configured-model", got)
	}
}

var _ core.SessionModelStarter = (*Agent)(nil)
