package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/agent/acp"
	"github.com/chenhg5/cc-connect/core"
)

func init() {
	core.RegisterAgent("gemini", New)
}

// Agent drives the Gemini CLI in headless mode using -p --output-format stream-json.
//
// Modes (maps to Gemini CLI approval flags):
//   - "default":   standard approval mode (prompt for each tool use)
//   - "auto_edit": auto-approve edit tools, ask for others
//   - "yolo":      auto-approve all tools (-y / --approval-mode yolo)
//   - "plan":      read-only plan mode (--approval-mode plan)
type Agent struct {
	workDir      string
	model        string
	mode         string
	cmd          string   // CLI binary name, default "gemini"
	cliExtraArgs []string // extra args from cmd after the binary name
	configEnv    []string // env vars from [projects.agent.options.env]
	timeout      time.Duration
	providers    []core.ProviderConfig
	activeIdx    int
	sessionEnv   []string

	// discoveredModels caches the first non-empty catalog (CLI-reported or API)
	// for this agent's lifetime. An empty result is never stored, so a probe that
	// failed (pre-0.67 CLI, wrapper command) is retried on the next call.
	discoveredModels []core.ModelOption

	mu sync.RWMutex
}

func New(opts map[string]any) (core.Agent, error) {
	workDir, _ := opts["work_dir"].(string)
	if workDir == "" {
		workDir = "."
	}
	model, _ := opts["model"].(string)
	mode, _ := opts["mode"].(string)
	mode = normalizeMode(mode)
	cmd, extraArgs := core.ParseCmdOpts(opts, "gemini")

	var timeoutMins int64
	switch v := opts["timeout_mins"].(type) {
	case int64:
		timeoutMins = v
	case int:
		timeoutMins = int64(v)
	case float64:
		timeoutMins = int64(v)
	default:
		if v != nil {
			slog.Debug("gemini: timeout_mins has unexpected type", "type", fmt.Sprintf("%T", v))
		}
	}
	var timeout time.Duration
	if timeoutMins > 0 {
		timeout = time.Duration(timeoutMins) * time.Minute
	}

	// backend selects the transport. Headless stays the default: it only needs
	// `-p --output-format stream-json`. "acp" keeps one `gemini --acp` process per
	// conversation, which is what makes live /model, /mode, and /stop possible.
	backend, _ := opts["backend"].(string)
	backend = strings.ToLower(strings.TrimSpace(backend))
	switch backend {
	case "", "headless":
		backend = "headless"
	case "acp":
	default:
		return nil, fmt.Errorf("gemini: unknown backend %q (want \"headless\" or \"acp\")", backend)
	}

	if _, err := exec.LookPath(cmd); err != nil {
		return nil, fmt.Errorf("gemini: %q CLI not found in PATH, install with: npm i -g @google/gemini-cli", cmd)
	}

	a := &Agent{
		workDir:      workDir,
		model:        model,
		mode:         mode,
		cmd:          cmd,
		cliExtraArgs: extraArgs,
		configEnv:    core.ParseConfigEnv(opts),
		timeout:      timeout,
		activeIdx:    -1,
	}
	if backend == "acp" {
		return newACPBackend(a)
	}
	return a, nil
}

func normalizeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "yolo", "auto", "force", "bypasspermissions":
		return "yolo"
	case "auto_edit", "autoedit", "edit", "acceptedits":
		return "auto_edit"
	case "plan":
		return "plan"
	default:
		return "default"
	}
}

func (a *Agent) Name() string { return "gemini" }

func (a *Agent) SetWorkDir(dir string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.workDir = dir
	// The project's own .gemini/settings.json can change the reported catalog.
	a.discoveredModels = nil
	slog.Info("gemini: work_dir changed", "work_dir", dir)
}

func (a *Agent) GetWorkDir() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.workDir
}

func (a *Agent) SetModel(model string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.model = model
	slog.Info("gemini: model changed", "model", model)
}

func (a *Agent) GetModel() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return core.GetProviderModel(a.providers, a.activeIdx, a.model)
}

func (a *Agent) configuredModels() []core.ModelOption {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return core.GetProviderModels(a.providers, a.activeIdx)
}

func (a *Agent) AvailableModels(ctx context.Context) []core.ModelOption {
	if models := a.configuredModels(); len(models) > 0 {
		return models
	}
	if models := a.cliCatalog(ctx); len(models) > 0 {
		return models
	}
	return geminiFallbackModels()
}

// cliCatalog returns the model catalog the installed CLI reports for the
// signed-in account, which is the only source that knows about preview, GA, and
// account-gated models. It falls back to the API list (GEMINI_API_KEY) and then
// to the static catalog in geminiFallbackModels.
func (a *Agent) cliCatalog(ctx context.Context) []core.ModelOption {
	a.mu.RLock()
	cached := a.discoveredModels
	a.mu.RUnlock()
	if len(cached) > 0 {
		return cached
	}

	models := a.discoverModelsFromCLI(ctx)
	if len(models) == 0 {
		models = a.fetchModelsFromAPI(ctx)
	}
	if len(models) == 0 {
		return nil
	}

	a.mu.Lock()
	a.discoveredModels = models
	a.mu.Unlock()
	return models
}

// discoverModelsFromCLI runs `gemini models -o json` (CLI >= 0.67). The flag
// exits before the TUI/auth refresh, so stdout is clean JSON. Older CLIs reject
// the subcommand and yield no models.
func (a *Agent) discoverModelsFromCLI(ctx context.Context) []core.ModelOption {
	a.mu.RLock()
	cmd := a.cmd
	extraArgs := append([]string{}, a.cliExtraArgs...)
	workDir := a.workDir
	extraEnv := append([]string(nil), a.configEnv...)
	extraEnv = append(extraEnv, a.providerEnvLocked()...)
	extraEnv = append(extraEnv, a.sessionEnv...)
	a.mu.RUnlock()

	args := append(append([]string{}, extraArgs...), "models", "-o", "json")
	c := exec.CommandContext(ctx, cmd, args...)
	c.Dir = workDir
	c.Env = core.MergeEnv(os.Environ(), extraEnv)
	out, err := c.Output()
	if err != nil {
		// A pre-0.67 CLI rejects the subcommand; surface its first stderr line so
		// a persistently failing probe is diagnosable at debug level.
		stderr := ""
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			if line, _, _ := strings.Cut(strings.TrimSpace(string(exitErr.Stderr)), "\n"); line != "" {
				stderr = line
			}
		}
		slog.Debug("gemini: model discovery failed", "cmd", cmd, "error", err, "stderr", stderr)
		return nil
	}
	return parseModelCatalog(out)
}

// parseModelCatalog decodes the `gemini models -o json` payload, which is an
// array of model records. Any other shape yields no models so the caller can
// fall back rather than report a partial catalog.
func parseModelCatalog(data []byte) []core.ModelOption {
	type record struct {
		ModelID     string `json:"modelId"`
		ID          string `json:"id"`
		DisplayName string `json:"displayName"`
		Description string `json:"description"`
	}
	var records []record
	if err := json.Unmarshal(data, &records); err != nil {
		return nil
	}

	seen := make(map[string]bool, len(records))
	models := make([]core.ModelOption, 0, len(records))
	for _, r := range records {
		// Model ids only. A `name` field is a display string on most CLIs and
		// would produce ids that `/model <id>` cannot resolve.
		name := firstNonEmpty(r.ModelID, r.ID)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		models = append(models, core.ModelOption{
			Name: name,
			Desc: firstNonEmpty(r.DisplayName, r.Description),
		})
	}
	return models
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

// geminiFallbackModels mirrors the CLI's own selectable list closely enough to
// stay useful when no catalog can be discovered. It is deliberately a catalog,
// not a default: the configured `model` option (or the CLI default) decides
// which model actually runs.
// Mirrors the selectable list of Gemini CLI 0.71 (`models.ts`), minus preview
// entries that require account access. Refreshed catalogues come from discovery;
// this list only answers when no probe works.
func geminiFallbackModels() []core.ModelOption {
	return []core.ModelOption{
		{Name: "gemini-3.1-pro-preview", Desc: "Gemini 3.1 Pro Preview"},
		{Name: "gemini-3.5-flash", Desc: "Gemini 3.5 Flash"},
		{Name: "gemini-3.1-flash-lite", Desc: "Gemini 3.1 Flash Lite"},
		{Name: "gemini-2.5-pro", Desc: "Gemini 2.5 Pro"},
		{Name: "gemini-2.5-flash", Desc: "Gemini 2.5 Flash"},
	}
}

func (a *Agent) fetchModelsFromAPI(ctx context.Context) []core.ModelOption {
	apiKey := os.Getenv("GEMINI_API_KEY")
	if apiKey == "" {
		apiKey = os.Getenv("GOOGLE_API_KEY")
	}
	if apiKey == "" {
		return nil
	}

	url := "https://generativelanguage.googleapis.com/v1beta/models?key=" + apiKey
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		slog.Debug("gemini: failed to fetch models", "error", err)
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}

	var result struct {
		Models []struct {
			Name        string `json:"name"`
			DisplayName string `json:"displayName"`
			Description string `json:"description"`
		} `json:"models"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil
	}

	var models []core.ModelOption
	for _, m := range result.Models {
		id := strings.TrimPrefix(m.Name, "models/")
		if !strings.HasPrefix(id, "gemini-") {
			continue
		}
		models = append(models, core.ModelOption{Name: id, Desc: m.DisplayName})
	}
	sort.Slice(models, func(i, j int) bool { return models[i].Name > models[j].Name })
	return models
}

func (a *Agent) SetSessionEnv(env []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sessionEnv = env
}

func (a *Agent) StartSession(ctx context.Context, sessionID string) (core.AgentSession, error) {
	return a.startSession(ctx, sessionID, "")
}

// StartSessionWithModel resumes one conversation with a model override without
// changing the agent-wide default. The engine requires this interface to accept
// a session-scoped `/model` or `/agent <type> <model>` choice for the next turn;
// without it the override is stored but silently never applied.
func (a *Agent) StartSessionWithModel(ctx context.Context, sessionID, model string) (core.AgentSession, error) {
	return a.startSession(ctx, sessionID, strings.TrimSpace(model))
}

func (a *Agent) startSession(ctx context.Context, sessionID, modelOverride string) (core.AgentSession, error) {
	a.mu.Lock()
	model := a.model
	mode := a.mode
	cmd := a.cmd
	extraArgs := append([]string{}, a.cliExtraArgs...)
	workDir := a.workDir
	timeout := a.timeout
	extraEnv := append([]string(nil), a.configEnv...)
	extraEnv = append(extraEnv, a.providerEnvLocked()...)
	extraEnv = append(extraEnv, a.sessionEnv...)
	if a.activeIdx >= 0 && a.activeIdx < len(a.providers) {
		if m := a.providers[a.activeIdx].Model; m != "" {
			model = m
		}
	}
	// An explicit per-session choice outranks both the configured model and the
	// active provider's model: the user asked for this conversation to run on it.
	if modelOverride != "" {
		model = modelOverride
	}
	a.mu.Unlock()

	return newGeminiSession(ctx, cmd, extraArgs, workDir, model, mode, sessionID, extraEnv, timeout)
}

// ListSessions reads sessions from ~/.gemini/tmp/<project_hash>/chats/.
func (a *Agent) ListSessions(_ context.Context) ([]core.AgentSessionInfo, error) {
	return listGeminiSessions(a.workDir)
}

func (a *Agent) DeleteSession(_ context.Context, sessionID string) error {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("gemini: cannot determine home dir: %w", err)
	}
	chatsDir := filepath.Join(homeDir, ".gemini", "tmp", geminiProjectSlug(a.workDir), "chats")
	// Session files are named session-<timestamp>-<uuid_prefix>.json, not <uuid>.json.
	// Scan the directory to find the file containing the matching sessionId.
	entries, err := os.ReadDir(chatsDir)
	if err != nil {
		return fmt.Errorf("session file not found: %s", sessionID)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		fpath := filepath.Join(chatsDir, entry.Name())
		data, err := os.ReadFile(fpath)
		if err != nil {
			continue
		}
		var sf struct {
			SessionID string `json:"sessionId"`
		}
		if json.Unmarshal(data, &sf) == nil && sf.SessionID == sessionID {
			return os.Remove(fpath)
		}
	}
	return fmt.Errorf("session file not found: %s", sessionID)
}

func (a *Agent) Stop() error { return nil }

// ── ModeSwitcher ────────────────────────────────────────────────

func (a *Agent) SetMode(mode string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mode = normalizeMode(mode)
	slog.Info("gemini: mode changed", "mode", a.mode)
}

func (a *Agent) GetMode() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mode
}

func (a *Agent) PermissionModes() []core.PermissionModeInfo {
	return []core.PermissionModeInfo{
		{Key: "default", Name: "Default", NameZh: "默认", Desc: "Prompt for approval on each tool use", DescZh: "每次工具调用都需要确认"},
		{Key: "auto_edit", Name: "Auto Edit", NameZh: "自动编辑", Desc: "Auto-approve edit tools, ask for others", DescZh: "编辑工具自动通过，其他仍需确认"},
		{Key: "yolo", Name: "YOLO", NameZh: "全自动", Desc: "Auto-approve all tool calls", DescZh: "自动批准所有工具调用"},
		{Key: "plan", Name: "Plan", NameZh: "规划模式", Desc: "Read-only plan mode, no execution", DescZh: "只读规划模式，不做修改"},
	}
}

// ── CommandProvider implementation ────────────────────────────

func (a *Agent) CommandDirs() []string {
	absDir, err := filepath.Abs(a.workDir)
	if err != nil {
		absDir = a.workDir
	}
	dirs := []string{filepath.Join(absDir, ".gemini", "commands")}
	if home, err := os.UserHomeDir(); err == nil {
		dirs = append(dirs, filepath.Join(home, ".gemini", "commands"))
	}
	return dirs
}

// ── SkillProvider implementation ──────────────────────────────

func (a *Agent) SkillDirs() []string {
	absDir, err := filepath.Abs(a.workDir)
	if err != nil {
		absDir = a.workDir
	}
	dirs := []string{filepath.Join(absDir, ".gemini", "skills")}
	if home, err := os.UserHomeDir(); err == nil {
		dirs = append(dirs, filepath.Join(home, ".gemini", "skills"))
	}
	return dirs
}

// ── ContextCompressor implementation ──────────────────────────
// Gemini CLI has no interactive compress/compact command.
// Return "" so engine reports "not supported" instead of sending
// a bogus "/compress" prompt to the model.

func (a *Agent) CompressCommand() string { return "" }

// ── MemoryFileProvider implementation ─────────────────────────

func (a *Agent) ProjectMemoryFile() string {
	absDir, err := filepath.Abs(a.workDir)
	if err != nil {
		absDir = a.workDir
	}
	return filepath.Join(absDir, "GEMINI.md")
}

func (a *Agent) GlobalMemoryFile() string {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(homeDir, ".gemini", "GEMINI.md")
}

// ── ProviderSwitcher ────────────────────────────────────────────

func (a *Agent) SetProviders(providers []core.ProviderConfig) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.providers = providers
	// The probe environment follows the active provider, so a stale catalog can
	// list models the new backend cannot serve.
	a.discoveredModels = nil
}

func (a *Agent) SetActiveProvider(name string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if name == "" {
		a.activeIdx = -1
		a.discoveredModels = nil
		slog.Info("gemini: provider cleared")
		return true
	}
	for i, p := range a.providers {
		if p.Name == name {
			a.activeIdx = i
			a.discoveredModels = nil
			slog.Info("gemini: provider switched", "provider", name)
			return true
		}
	}
	return false
}

func (a *Agent) GetActiveProvider() *core.ProviderConfig {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.activeIdx < 0 || a.activeIdx >= len(a.providers) {
		return nil
	}
	p := a.providers[a.activeIdx]
	return &p
}

func (a *Agent) ListProviders() []core.ProviderConfig {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make([]core.ProviderConfig, len(a.providers))
	copy(result, a.providers)
	return result
}

func (a *Agent) providerEnvLocked() []string {
	if a.activeIdx < 0 || a.activeIdx >= len(a.providers) {
		return nil
	}
	p := a.providers[a.activeIdx]
	var env []string
	if p.APIKey != "" {
		env = append(env, "GEMINI_API_KEY="+p.APIKey)
	}
	for k, v := range p.Env {
		env = append(env, k+"="+v)
	}
	return env
}

// ── Session listing ─────────────────────────────────────────────

// GetSessionHistory reads the saved Gemini conversation for /history after a
// switch, so a session moved by /agent or /switch can show what the Gemini CLI
// already has instead of an empty transcript.
func (a *Agent) GetSessionHistory(ctx context.Context, sessionID string, limit int) ([]core.HistoryEntry, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("gemini: cannot determine home dir: %w", err)
	}
	chatsDir := filepath.Join(homeDir, ".gemini", "tmp", geminiProjectSlug(a.GetWorkDir()), "chats")
	files, err := os.ReadDir(chatsDir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("gemini: read chats dir: %w", err)
	}

	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(chatsDir, file.Name()))
		if err != nil {
			slog.Warn("gemini: skip unreadable session file", "path", file.Name(), "error", err)
			continue
		}
		var sf sessionFile
		if err := json.Unmarshal(data, &sf); err != nil || sf.SessionID != sessionID || sf.Kind == "subagent" {
			continue
		}
		var history []core.HistoryEntry
		for _, msg := range sf.Messages {
			role := "assistant"
			switch msg.Type {
			case "user":
				role = "user"
			case "gemini", "assistant":
			default:
				continue
			}
			if content := strings.TrimSpace(msg.textContent()); content != "" {
				history = append(history, core.HistoryEntry{Role: role, Content: content})
			}
		}
		if limit > 0 && len(history) > limit {
			history = history[len(history)-limit:]
		}
		return history, nil
	}
	return nil, fmt.Errorf("gemini: session %q not found", sessionID)
}

// WorkspaceAgentOptions keeps this agent's settings when the engine builds a
// per-workspace agent, so a multi-workspace project keeps its model, mode,
// binary, and env instead of falling back to project defaults.
func (a *Agent) WorkspaceAgentOptions() map[string]any {
	a.mu.RLock()
	defer a.mu.RUnlock()

	opts := map[string]any{
		"model":        a.model,
		"mode":         a.mode,
		"timeout_mins": int64(a.timeout / time.Minute),
	}
	if a.cmd != "" {
		// core.ParseCmdOpts takes a string; join so extra args survive the
		// round trip through strings.Fields.
		opts["cmd"] = strings.Join(append([]string{a.cmd}, a.cliExtraArgs...), " ")
	}
	if len(a.configEnv) > 0 {
		env := make(map[string]string, len(a.configEnv))
		for _, entry := range a.configEnv {
			if key, value, ok := strings.Cut(entry, "="); ok {
				env[key] = value
			}
		}
		opts["env"] = env
	}
	return opts
}

// geminiProjectSlug looks up the directory name Gemini CLI uses under ~/.gemini/tmp/
// for a given project path. It reads ~/.gemini/projects.json (the CLI's slug registry)
// and falls back to a slugified basename if the project isn't registered.
func geminiProjectSlug(workDir string) string {
	abs, err := filepath.Abs(workDir)
	if err != nil {
		abs = workDir
	}

	homeDir, err := os.UserHomeDir()
	if err != nil {
		return slugify(filepath.Base(abs))
	}

	// Read the Gemini CLI project registry
	data, err := os.ReadFile(filepath.Join(homeDir, ".gemini", "projects.json"))
	if err == nil {
		var registry struct {
			Projects map[string]string `json:"projects"`
		}
		if json.Unmarshal(data, &registry) == nil {
			// Normalize path for lookup (Gemini CLI uses path.normalize)
			normalized := filepath.Clean(abs)
			if slug, ok := registry.Projects[normalized]; ok {
				return slug
			}
		}
	}

	// Fallback: replicate Gemini CLI's slugify logic
	return slugify(filepath.Base(abs))
}

// slugify replicates the Gemini CLI's slug generation:
// lowercase, replace non-alphanumeric with hyphens, collapse consecutive hyphens.
func slugify(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	// Collapse consecutive hyphens and trim
	result := b.String()
	for strings.Contains(result, "--") {
		result = strings.ReplaceAll(result, "--", "-")
	}
	result = strings.Trim(result, "-")
	if result == "" {
		result = "project"
	}
	return result
}

// sessionFile represents the JSON structure of a Gemini CLI session file.
type sessionFile struct {
	SessionID   string           `json:"sessionId"`
	ProjectHash string           `json:"projectHash"`
	StartTime   time.Time        `json:"startTime"`
	LastUpdated time.Time        `json:"lastUpdated"`
	Messages    []sessionMessage `json:"messages"`
	Kind        string           `json:"kind"`
}

// sessionMessage represents a message in the Gemini session file.
// The Content field is flexible: Gemini CLI can serialize it as either
// a plain string or an array of {text: "..."} parts.
type sessionMessage struct {
	Type       string          `json:"type"`
	RawContent json.RawMessage `json:"content"`
}

// textContent extracts text from the flexible content field.
func (m *sessionMessage) textContent() string {
	if len(m.RawContent) == 0 {
		return ""
	}
	// Try as plain string first
	var s string
	if json.Unmarshal(m.RawContent, &s) == nil {
		return s
	}
	// Try as array of {text: "..."} parts
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(m.RawContent, &parts) == nil {
		var texts []string
		for _, p := range parts {
			if p.Text != "" {
				texts = append(texts, p.Text)
			}
		}
		return strings.Join(texts, "\n")
	}
	return ""
}

func listGeminiSessions(workDir string) ([]core.AgentSessionInfo, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("gemini: cannot determine home dir: %w", err)
	}

	slug := geminiProjectSlug(workDir)
	chatsDir := filepath.Join(homeDir, ".gemini", "tmp", slug, "chats")

	entries, err := os.ReadDir(chatsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("gemini: read chats dir: %w", err)
	}

	var sessions []core.AgentSessionInfo
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}

		data, err := os.ReadFile(filepath.Join(chatsDir, entry.Name()))
		if err != nil {
			continue
		}

		var sf sessionFile
		if json.Unmarshal(data, &sf) != nil || sf.SessionID == "" {
			continue
		}

		// Skip subagent sessions (internal agent-spawned sessions)
		if sf.Kind == "subagent" {
			continue
		}

		// Skip sessions with no user messages
		hasUserMsg := false
		for _, msg := range sf.Messages {
			if msg.Type == "user" {
				hasUserMsg = true
				break
			}
		}
		if !hasUserMsg {
			continue
		}

		summary := extractSessionSummary(&sf)
		if utf8.RuneCountInString(summary) > 60 {
			summary = string([]rune(summary)[:60]) + "..."
		}

		msgCount := len(sf.Messages)
		modTime := sf.LastUpdated
		if modTime.IsZero() {
			modTime = sf.StartTime
		}

		sessions = append(sessions, core.AgentSessionInfo{
			ID:           sf.SessionID,
			Summary:      summary,
			MessageCount: msgCount,
			ModifiedAt:   modTime,
		})
	}

	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].ModifiedAt.After(sessions[j].ModifiedAt)
	})

	return sessions, nil
}

// extractSessionSummary picks the first meaningful user text as the session summary.
func extractSessionSummary(sf *sessionFile) string {
	for _, msg := range sf.Messages {
		if msg.Type != "user" {
			continue
		}
		text := strings.TrimSpace(msg.textContent())
		if text == "" {
			continue
		}
		for _, line := range strings.Split(text, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			if strings.HasPrefix(line, "{") && strings.HasSuffix(line, "}") {
				continue
			}
			return line
		}
	}
	if len(sf.SessionID) > 12 {
		return sf.SessionID[:12] + "..."
	}
	return sf.SessionID
}

// ── ACP backend ─────────────────────────────────────────────────

// acpModeIDs maps the config/headless approval-mode spelling onto the ids Gemini
// CLI actually publishes over ACP (`ApprovalMode` in its policy types). The two
// vocabularies agree except for auto_edit, which ACP spells autoEdit.
func acpModeID(mode string) string {
	if mode == "auto_edit" {
		return "autoEdit"
	}
	return mode
}

// geminiModeFromACP is the inverse mapping, so `/mode` renders the same
// vocabulary the project config uses regardless of the transport.
func geminiModeFromACP(mode string) string {
	if mode == "autoEdit" {
		return "auto_edit"
	}
	return mode
}

// newACPBackend builds the `backend = "acp"` form of this agent.
func newACPBackend(a *Agent) (core.Agent, error) {
	inner, err := newACPTransport(a)
	if err != nil {
		return nil, err
	}
	return &acpAgent{Agent: a, inner: inner}, nil
}

// acpTransportOptions builds the options handed to the generic ACP adapter. It is
// a pure function so the wrapper is testable without a live CLI.
func acpTransportOptions(a *Agent) map[string]any {
	opts := map[string]any{
		"work_dir":     a.workDir,
		"cmd":          a.cmd,
		"args":         append(append([]string{}, a.cliExtraArgs...), "--acp"),
		"display_name": "Gemini ACP",
	}
	if mode := acpModeID(a.mode); mode != "" {
		opts["mode"] = mode
	}
	// Project env (`[projects.agent.options.env]`) is inherited by the ACP
	// subprocess. Provider API keys are NOT forwarded: the engine wires providers
	// after CreateAgent, so configure GEMINI_API_KEY through env or rely on the
	// CLI's own login for this backend.
	if env := envMap(a.configEnv); len(env) > 0 {
		opts["env"] = env
	}
	return opts
}

// newACPTransport starts the generic ACP adapter against `gemini --acp`.
func newACPTransport(a *Agent) (core.Agent, error) {
	inner, err := acp.New(acpTransportOptions(a))
	if err != nil {
		return nil, fmt.Errorf("gemini: acp backend: %w", err)
	}
	// The configured model has to be pushed explicitly: acp.New has no `model`
	// option, and without this `model = "..."` would be silently ignored while
	// `/model` still displayed it.
	if a.model != "" {
		if ms, ok := inner.(core.ModelSwitcher); ok {
			ms.SetModel(a.model)
		}
	}
	return inner, nil
}

func envMap(pairs []string) map[string]string {
	env := make(map[string]string, len(pairs))
	for _, entry := range pairs {
		if key, value, ok := strings.Cut(entry, "="); ok {
			env[key] = value
		}
	}
	return env
}

// acpAgent is the `backend = "acp"` form of the Gemini agent: Gemini's own
// command/skill/memory/provider metadata, with the transcript owned by the ACP
// transport.
type acpAgent struct {
	*Agent
	inner core.Agent
}

func (a *acpAgent) StartSession(ctx context.Context, sessionID string) (core.AgentSession, error) {
	return a.inner.StartSession(ctx, sessionID)
}

// StartSessionWithModel must go to the transport: the embedded headless agent
// implements the same interface and would spawn a `gemini -p` process instead.
func (a *acpAgent) StartSessionWithModel(ctx context.Context, sessionID, model string) (core.AgentSession, error) {
	if s, ok := a.inner.(core.SessionModelStarter); ok {
		return s.StartSessionWithModel(ctx, sessionID, model)
	}
	if ms, ok := a.inner.(core.ModelSwitcher); ok {
		ms.SetModel(model)
	}
	return a.inner.StartSession(ctx, sessionID)
}

func (a *acpAgent) SetWorkDir(dir string) {
	a.Agent.SetWorkDir(dir)
	if sw, ok := a.inner.(core.WorkDirSwitcher); ok {
		sw.SetWorkDir(dir)
	}
}

func (a *acpAgent) SetSessionEnv(env []string) {
	a.Agent.SetSessionEnv(env)
	if se, ok := a.inner.(core.SessionEnvInjector); ok {
		se.SetSessionEnv(env)
	}
}

func (a *acpAgent) SetModel(model string) {
	if ms, ok := a.inner.(core.ModelSwitcher); ok {
		ms.SetModel(model)
		return
	}
	a.Agent.SetModel(model)
}

func (a *acpAgent) GetModel() string {
	if ms, ok := a.inner.(core.ModelSwitcher); ok {
		if model := ms.GetModel(); model != "" {
			return model
		}
	}
	return a.Agent.GetModel()
}

func (a *acpAgent) AvailableModels(ctx context.Context) []core.ModelOption {
	if ms, ok := a.inner.(core.ModelSwitcher); ok {
		if models := ms.AvailableModels(ctx); len(models) > 0 {
			return models
		}
	}
	// Before the first ACP handshake there is no advertised catalog; fall back to
	// what the installed CLI reports so /model is usable from the start.
	return a.Agent.AvailableModels(ctx)
}

func (a *acpAgent) SetMode(mode string) {
	// Accept either vocabulary from the user (/mode autoEdit from the ACP picker,
	// /mode auto_edit from config familiarity), store the config spelling, and
	// forward the ACP id.
	a.Agent.SetMode(geminiModeFromACP(mode))
	if ms, ok := a.inner.(core.ModeSwitcher); ok {
		ms.SetMode(acpModeID(a.Agent.GetMode()))
	}
}

func (a *acpAgent) GetMode() string {
	if ms, ok := a.inner.(core.ModeSwitcher); ok {
		if mode := ms.GetMode(); mode != "" {
			return geminiModeFromACP(mode)
		}
	}
	return a.Agent.GetMode()
}

func (a *acpAgent) PermissionModes() []core.PermissionModeInfo {
	if pm, ok := a.inner.(core.ModeSwitcher); ok {
		if modes := pm.PermissionModes(); len(modes) > 0 {
			return modes
		}
	}
	// The ACP agent learns modes from the handshake; until then show the approval
	// modes the CLI supports.
	return a.Agent.PermissionModes()
}

// WorkspaceAgentOptions reuses the headless snapshot plus the backend itself, so
// a per-workspace agent does not silently fall back to the headless transport.
func (a *acpAgent) WorkspaceAgentOptions() map[string]any {
	opts := a.Agent.WorkspaceAgentOptions()
	opts["backend"] = "acp"
	return opts
}

var (
	_ core.ModelSwitcher       = (*acpAgent)(nil)
	_ core.ModeSwitcher        = (*acpAgent)(nil)
	_ core.SessionModelStarter = (*acpAgent)(nil)
	_ core.WorkDirSwitcher     = (*acpAgent)(nil)
)
