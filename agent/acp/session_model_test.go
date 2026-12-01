package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

// fakeModelServer answers JSON-RPC requests on a pipe-backed transport and
// records the methods it saw, so a test can pin which call was attempted and in
// which order.
type fakeModelServer struct {
	mu      sync.Mutex
	methods []string
	params  []json.RawMessage
	// respond returns the JSON body to send for a method, or ok=false to
	// answer with -32601 (method not found).
	respond func(method string) (body string, ok bool)
}

func (f *fakeModelServer) methodsSeen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.methods...)
}

func (f *fakeModelServer) paramsSeen() []json.RawMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]json.RawMessage(nil), f.params...)
}

func startFakeModelServer(t *testing.T, reqs *io.PipeReader, resps *io.PipeWriter, f *fakeModelServer) {
	t.Helper()
	go func() {
		sc := bufio.NewScanner(reqs)
		for sc.Scan() {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.Method == "" {
				continue
			}
			f.mu.Lock()
			f.methods = append(f.methods, req.Method)
			f.params = append(f.params, req.Params)
			f.mu.Unlock()
			body, ok := f.respond(req.Method)
			if !ok {
				_, _ = fmt.Fprintf(resps, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"method not found"}}`+"\n", req.ID)
				continue
			}
			_, _ = fmt.Fprintf(resps, `{"jsonrpc":"2.0","id":%s,"result":%s}`+"\n", req.ID, body)
		}
	}()
}

func TestAbsorbModels_GeminiBlock(t *testing.T) {
	cb := &fakeCallbacks{}
	s, _, _ := newTestSession(t, cb)
	defer s.Close()

	s.absorbModels(&acpModelsBlock{
		CurrentModelID: "gemini-3.1-pro-preview",
		AvailableModels: []acpModelInfo{
			{ModelID: "gemini-3.1-pro-preview", Name: "Gemini 3.1 Pro Preview"},
			{ModelID: "gemini-3.5-flash", Description: "fast"},
			{ModelID: ""},
		},
	})

	cb.mu.Lock()
	defer cb.mu.Unlock()
	if len(cb.models) != 1 {
		t.Fatalf("reportModels calls = %d, want 1", len(cb.models))
	}
	got := cb.models[0]
	if len(got) != 2 {
		t.Fatalf("models = %+v, want 2 (empty id dropped)", got)
	}
	if got[0].Name != "gemini-3.1-pro-preview" || got[0].Desc != "Gemini 3.1 Pro Preview" {
		t.Fatalf("models[0] = %+v", got[0])
	}
	if got[1].Name != "gemini-3.5-flash" || got[1].Desc != "fast" {
		t.Fatalf("models[1] = %+v", got[1])
	}
	if cb.modelCur[0] != "gemini-3.1-pro-preview" {
		t.Fatalf("current = %q", cb.modelCur[0])
	}
}

func TestAbsorbConfigOptions_ModelEntry(t *testing.T) {
	cb := &fakeCallbacks{}
	s, _, _ := newTestSession(t, cb)
	defer s.Close()

	s.absorbConfigOptions([]acpConfigOption{
		{ID: "thought_level", CurrentValue: "high"},
		{
			ID:           "model",
			CurrentValue: "gpt-x",
			Options: []acpModelChoice{
				{Value: "gpt-x", Name: "GPT X", Description: "fast"},
			},
		},
	})

	cb.mu.Lock()
	defer cb.mu.Unlock()
	if len(cb.models) != 1 || len(cb.models[0]) != 1 {
		t.Fatalf("reportModels = %+v, want one catalog", cb.models)
	}
	if got := cb.models[0][0]; got.Name != "gpt-x" || got.Alias != "GPT X" || got.Desc != "fast" {
		t.Fatalf("model = %+v", got)
	}
	if cb.modelCur[0] != "gpt-x" {
		t.Fatalf("current = %q, want gpt-x", cb.modelCur[0])
	}
}

func TestSetLiveModel_UsesStandardMethodWhenSupported(t *testing.T) {
	cb := &fakeCallbacks{}
	s, wResp, rReq := newTestSession(t, cb)
	defer s.Close()
	defer wResp.Close()

	server := &fakeModelServer{respond: func(method string) (string, bool) {
		if method != "session/set_config_option" {
			return "", false
		}
		return `{"configOptions":[{"id":"model","currentValue":"model-b"}]}`, true
	}}
	startFakeModelServer(t, rReq, wResp, server)

	if ok := s.SetLiveModel("model-b"); !ok {
		t.Fatal("SetLiveModel() = false, want true")
	}
	if got := server.methodsSeen(); len(got) != 1 || got[0] != "session/set_config_option" {
		t.Fatalf("methods = %v, want only session/set_config_option", got)
	}
	// The params are the contract with the backend: sessionId + configId + value.
	var params map[string]any
	if err := json.Unmarshal(server.paramsSeen()[0], &params); err != nil {
		t.Fatalf("params: %v", err)
	}
	if params["sessionId"] != "test-session-id" || params["configId"] != "model" || params["value"] != "model-b" {
		t.Fatalf("params = %v, want sessionId/configId=model/value=model-b", params)
	}
}

// Gemini CLI implements neither configOptions nor the standard config call: it
// only answers unstable_setSessionModel, so the adapter must fall back.
func TestSetLiveModel_FallsBackToUnstableSetSessionModel(t *testing.T) {
	cb := &fakeCallbacks{}
	s, wResp, rReq := newTestSession(t, cb)
	defer s.Close()
	defer wResp.Close()

	server := &fakeModelServer{respond: func(method string) (string, bool) {
		if method == "unstable_setSessionModel" {
			return `{}`, true
		}
		return "", false
	}}
	startFakeModelServer(t, rReq, wResp, server)

	if ok := s.SetLiveModel("gemini-4-neon"); !ok {
		t.Fatal("SetLiveModel() = false, want true via unstable_setSessionModel")
	}
	got := server.methodsSeen()
	want := []string{"session/set_config_option", "unstable_setSessionModel"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("methods = %v, want %v", got, want)
	}
	// The fallback's params are Gemini's own shape: sessionId + modelId.
	var params map[string]any
	if err := json.Unmarshal(server.paramsSeen()[1], &params); err != nil {
		t.Fatalf("params: %v", err)
	}
	if params["sessionId"] != "test-session-id" || params["modelId"] != "gemini-4-neon" {
		t.Fatalf("params = %v, want sessionId/modelId=gemini-4-neon", params)
	}
}

func TestSetLiveModel_RejectedByBothMethods(t *testing.T) {
	cb := &fakeCallbacks{}
	s, wResp, rReq := newTestSession(t, cb)
	defer s.Close()
	defer wResp.Close()

	server := &fakeModelServer{respond: func(string) (string, bool) { return "", false }}
	startFakeModelServer(t, rReq, wResp, server)

	if ok := s.SetLiveModel("nope"); ok {
		t.Fatal("SetLiveModel() = true, want false when both methods are missing")
	}
	if got := server.methodsSeen(); len(got) != 2 {
		t.Fatalf("methods = %v, want both attempts", got)
	}
}

func TestSetLiveModel_RejectsEmptyInputs(t *testing.T) {
	cb := &fakeCallbacks{}
	s, _, _ := newTestSession(t, cb)
	defer s.Close()

	if s.SetLiveModel("") {
		t.Fatal("SetLiveModel(\"\") = true, want false")
	}
}

func TestAgent_ModelCacheAndOverride(t *testing.T) {
	a := &Agent{}
	if got := a.AvailableModels(context.Background()); got != nil {
		t.Fatalf("AvailableModels() before handshake = %v, want nil", got)
	}
	if got := a.GetModel(); got != "" {
		t.Fatalf("GetModel() before handshake = %q, want empty", got)
	}

	a.reportModels("model-from-server", []core.ModelOption{{Name: "model-a"}, {Name: "model-b"}})
	if got := a.GetModel(); got != "model-from-server" {
		t.Fatalf("GetModel() = %q", got)
	}
	if got := a.AvailableModels(context.Background()); len(got) != 2 || got[0].Name != "model-a" {
		t.Fatalf("AvailableModels() = %v", got)
	}

	// An explicit /model choice must survive a later handshake reporting the
	// model persisted at session creation.
	a.SetModel("model-b")
	a.reportModels("model-a", nil)
	if got := a.GetModel(); got != "model-b" {
		t.Fatalf("GetModel() = %q after server report, want the /model override", got)
	}
	if got := a.AvailableModels(context.Background()); len(got) != 2 {
		t.Fatalf("catalog clobbered by a current-value report: %v", got)
	}
}

// /model is only accepted by the engine because the ACP agent implements
// core.SessionModelStarter; the stored override is what the next handshake
// re-applies, so it must be set before the spawn is attempted.
func TestAgent_StartSessionWithModelStoresTheOverride(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fake-acp")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	a := &Agent{cmd: bin, workDir: dir}

	// The handshake cannot complete against a process that exits, so the error is
	// expected; the override must already be recorded.
	if _, err := a.StartSessionWithModel(context.Background(), "", "gemini-4-neon"); err == nil {
		t.Log("handshake unexpectedly succeeded")
	}
	if got := a.GetModel(); got != "gemini-4-neon" {
		t.Fatalf("GetModel() = %q, want gemini-4-neon", got)
	}
}

// The handshake is what fills the catalog in production: a `session/new` reply
// carrying Gemini's models block must reach the agent callback, and a pending
// /model override must be re-applied after it.
func TestSession_HandshakeAbsorbsGeminiModelsBlock(t *testing.T) {
	cb := &fakeCallbacks{}
	s, wResp, rReq := newTestSession(t, cb)
	defer s.Close()
	defer wResp.Close()

	server := &fakeModelServer{respond: func(method string) (string, bool) {
		switch method {
		case "initialize":
			return `{"protocolVersion":1,"agentCapabilities":{}}`, true
		case "session/new":
			return `{"sessionId":"sess-1","models":{"currentModelId":"gemini-3.1-pro-preview","availableModels":[{"modelId":"gemini-3.1-pro-preview","name":"Gemini 3.1 Pro Preview"},{"modelId":"gemini-3.5-flash"}]}}`, true
		case "unstable_setSessionModel":
			return `{}`, true
		}
		return "", false
	}}
	startFakeModelServer(t, rReq, wResp, server)

	if err := s.handshake("", ""); err != nil {
		t.Fatalf("handshake() error = %v", err)
	}

	cb.mu.Lock()
	if len(cb.models) != 1 || len(cb.models[0]) != 2 {
		cb.mu.Unlock()
		t.Fatalf("reportModels = %+v, want the two advertised models", cb.models)
	}
	if cb.modelCur[0] != "gemini-3.1-pro-preview" {
		cb.mu.Unlock()
		t.Fatalf("current model = %q", cb.modelCur[0])
	}
	cb.mu.Unlock()

	// A pending override is applied right after the handshake; this backend only
	// answers unstable_setSessionModel, so the fallback is what lands.
	if ok := s.SetLiveModel("gemini-5-x"); !ok {
		t.Fatal("SetLiveModel() after handshake = false, want true")
	}
	got := server.methodsSeen()
	last := got[len(got)-1]
	if last != "unstable_setSessionModel" && last != "session/set_config_option" {
		t.Fatalf("methods = %v, want a model switch after the handshake", got)
	}
}
