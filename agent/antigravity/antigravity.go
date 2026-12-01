package antigravity

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"
)

func init() {
	core.RegisterAgent("antigravity", New)
}

// Agent drives the Antigravity CLI (agy) in headless mode.
//
// Modes (maps to agy approval and sandbox flags):
//   - "default":   ask for each tool through the cc-connect permission bridge
//   - "yolo":      auto-approve all tools (--dangerously-skip-permissions)
//   - "plan":      read-only plan mode with terminal sandbox constraints (--sandbox)
type Agent struct {
	effort       string
	workDir      string
	model        string
	mode         string
	cmd          string   // CLI binary name, default "agy"
	cliExtraArgs []string // extra args from cmd after the binary name
	configEnv    []string // env vars from [projects.agent.options.env]
	timeout      time.Duration
	providers    []core.ProviderConfig
	activeIdx    int

	// discoveredModels caches the first non-empty catalog the CLI reported for
	// this agent. An empty answer is never stored, so a failed probe is retried.
	discoveredModels []core.ModelOption

	// usageReport caches the last quota probe so the reply footer (1.5s budget)
	// never spawns agy on its own.
	usageReport    *core.UsageReport
	usageFetchedAt time.Time
	sessionEnv     []string
	mu             sync.RWMutex
}

func New(opts map[string]any) (core.Agent, error) {
	workDir, _ := opts["work_dir"].(string)
	if workDir == "" {
		workDir = "."
	}
	model, _ := opts["model"].(string)
	effort := normalizeEffort(opts["reasoning_effort"])
	mode, _ := opts["mode"].(string)
	mode = normalizeMode(mode)
	cmd, extraArgs := core.ParseCmdOpts(opts, "agy")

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
			slog.Debug("antigravity: timeout_mins has unexpected type", "type", fmt.Sprintf("%T", v))
		}
	}
	var timeout time.Duration
	if timeoutMins > 0 {
		timeout = time.Duration(timeoutMins) * time.Minute
	}

	if _, err := exec.LookPath(cmd); err != nil {
		return nil, fmt.Errorf("antigravity: %q CLI not found in PATH, install from: https://antigravity.google/docs/cli-overview", cmd)
	}

	return &Agent{
		effort:       effort,
		workDir:      workDir,
		model:        model,
		mode:         mode,
		cmd:          cmd,
		cliExtraArgs: extraArgs,
		configEnv:    core.ParseConfigEnv(opts),
		timeout:      timeout,
		activeIdx:    -1,
	}, nil
}

func normalizeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "yolo", "auto", "force", "bypasspermissions":
		return "yolo"
	case "plan", "sandbox":
		return "plan"
	default:
		return "default"
	}
}

func (a *Agent) Name() string { return "antigravity" }

func (a *Agent) SetWorkDir(dir string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.workDir = dir
	// The workspace's own .agents config can change what the CLI reports.
	a.discoveredModels = nil
	slog.Info("antigravity: work_dir changed", "work_dir", dir)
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
	slog.Info("antigravity: model changed", "model", model)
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
	if models := a.cachedCatalog(ctx); len(models) > 0 {
		return models
	}
	return antigravityFallbackModels()
}

// cachedCatalog returns the catalog the installed CLI reports for the signed-in
// account (`agy models`), which is the only source that knows about plan-gated
// and effort-suffixed slugs. An empty answer is never cached, so a failure is
// retried on the next call; a provider or work-dir change clears the cache
// because it changes what the CLI would report.
func (a *Agent) cachedCatalog(ctx context.Context) []core.ModelOption {
	a.mu.RLock()
	cached := a.discoveredModels
	a.mu.RUnlock()
	if len(cached) > 0 {
		return cached
	}

	models := a.discoverModelsFromCLI(ctx)
	if len(models) == 0 {
		// The API list is a fallback only: it includes ids agy may not accept, so
		// caching it would shadow a later working CLI probe.
		return a.fetchModelsFromAPI(ctx)
	}

	a.mu.Lock()
	a.discoveredModels = models
	a.mu.Unlock()
	return models
}

// discoverModelsFromCLI runs `agy models --output-format json` and falls back to
// parsing the plain listing, whose first column is the slug `--model` accepts.
func (a *Agent) discoverModelsFromCLI(ctx context.Context) []core.ModelOption {
	a.mu.RLock()
	cmd := a.cmd
	extraArgs := append([]string{}, a.cliExtraArgs...)
	workDir := a.workDir
	extraEnv := append([]string(nil), a.configEnv...)
	extraEnv = append(extraEnv, a.providerEnvLocked()...)
	extraEnv = append(extraEnv, a.sessionEnv...)
	a.mu.RUnlock()

	run := func(args []string) ([]byte, error) {
		c := exec.CommandContext(ctx, cmd, append(append([]string{}, extraArgs...), args...)...)
		c.Dir = workDir
		c.Env = core.MergeEnv(os.Environ(), extraEnv)
		return c.Output()
	}

	if out, err := run([]string{"models", "--output-format", "json"}); err == nil {
		if models := parseAgyModelJSON(out); len(models) > 0 {
			return models
		}
	}
	out, err := run([]string{"models"})
	if err != nil {
		slog.Debug("antigravity: model discovery failed", "cmd", cmd, "error", err)
		return nil
	}
	return parseAgyModelListing(string(out))
}

// parseAgyModelJSON accepts the shapes the CLI may emit: a bare array of records
// or an object wrapping one. Only slug-bearing fields are read, so a display
// name never becomes an id `/model <id>` cannot resolve.
func parseAgyModelJSON(data []byte) []core.ModelOption {
	type record struct {
		Slug        string `json:"slug"`
		ModelID     string `json:"modelId"`
		ID          string `json:"id"`
		DisplayName string `json:"displayName"`
		Description string `json:"description"`
	}
	var records []record
	if err := json.Unmarshal(data, &records); err != nil {
		var wrap struct {
			Models []record `json:"models"`
		}
		if json.Unmarshal(data, &wrap) != nil {
			return nil
		}
		records = wrap.Models
	}

	seen := make(map[string]bool, len(records))
	models := make([]core.ModelOption, 0, len(records))
	for _, r := range records {
		name := firstNonEmpty(r.Slug, r.ModelID, r.ID)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		models = append(models, core.ModelOption{
			Name: name,
			Desc: firstNonEmpty(r.DisplayName, r.Description),
		})
	}
	if len(models) == 0 {
		return nil
	}
	return models
}

// modelSlugPattern matches `agy`'s model slugs, e.g. gemini-4-neon-xhigh.
var modelSlugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*[a-z0-9]$`)

// parseAgyModelListing reads the plain `agy models` table: one model per line,
// slug first, display name after it.
func parseAgyModelListing(out string) []core.ModelOption {
	seen := map[string]bool{}
	var models []core.ModelOption
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		slug := fields[0]
		if strings.HasSuffix(line, ":") || !modelSlugPattern.MatchString(slug) || seen[slug] {
			continue
		}
		// A row of prose is not a model row.
		if len(fields) == 1 && !strings.ContainsAny(slug, "-.") && !strings.ContainsAny(slug, "0123456789") {
			continue
		}
		seen[slug] = true
		desc := strings.TrimSpace(strings.Join(fields[1:], " "))
		models = append(models, core.ModelOption{Name: slug, Desc: desc})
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

// antigravityFallbackModels mirrors the model families Antigravity documents for
// paid plans, minus the legacy slugs it retires. It is a catalogue, not a
// default: which model runs is decided by the configured `model` option (empty =
// the CLI's own plan default, which for eligible plans is Gemini 4 Neon).
func antigravityFallbackModels() []core.ModelOption {
	return []core.ModelOption{
		{Name: "gemini-4-neon", Desc: "Gemini 4 Neon"},
		{Name: "gemini-4-carbon", Desc: "Gemini 4 Carbon"},
		{Name: "gemini-4-argon", Desc: "Gemini 4 Argon"},
		{Name: "gemini-4-hydrogen", Desc: "Gemini 4 Hydrogen"},
		{Name: "gemini-3.8-flash", Desc: "Gemini 3.8 Flash"},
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
		slog.Debug("antigravity: failed to fetch models", "error", err)
		return nil
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return nil
	}

	var result struct {
		Models []struct {
			Name        string `json:"name"`
			DisplayName string `json:"displayName"`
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
	// sessionEnv is part of the discovery probe environment.
	a.discoveredModels = nil
}

func (a *Agent) StartSession(ctx context.Context, sessionID string) (core.AgentSession, error) {
	return a.startSession(ctx, sessionID, "", "")
}

// StartSessionWithRuntime resumes one conversation with BOTH a model and an
// effort override. The engine needs this to accept `/agent antigravity <model>
// <reasoning>` in one command; without it that command is accepted and then the
// next turn fails with "does not support per-session reasoning".
func (a *Agent) StartSessionWithRuntime(ctx context.Context, sessionID, model, reasoningEffort string) (core.AgentSession, error) {
	return a.startSession(ctx, sessionID, model, normalizeEffort(reasoningEffort))
}

// ValidateSessionRuntime rejects an effort level agy never accepts, and a model
// the signed-in account does not advertise. An empty catalogue (CLI probe
// failed, or not signed in yet) accepts any model so a newer agy is not refused
// by a stale list.
func (a *Agent) ValidateSessionRuntime(model, reasoningEffort string) error {
	effort := strings.TrimSpace(strings.ToLower(reasoningEffort))
	if effort != "" {
		normalized := normalizeEffort(effort)
		if normalized == "" {
			return fmt.Errorf("unknown reasoning effort %q (agy accepts %s)",
				reasoningEffort, strings.Join(a.AvailableReasoningEfforts(), ", "))
		}
		if normalized != effort {
			// Config accepts aliases (extra -> xhigh, minimal -> low) but a runtime
			// selection must name a level agy publishes, so a caller that meant one of
			// the aliases gets told the canonical value instead of a silent remap.
			return fmt.Errorf("reasoning effort %q is not an agy level; use %q (agy accepts %s)",
				reasoningEffort, normalized, strings.Join(a.AvailableReasoningEfforts(), ", "))
		}
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return nil
	}
	// Validate against what can actually run: a configured provider's models, then
	// the CLI's own report. Never the static display catalogue (it may be stale),
	// and never the Gemini API fallback (it lists ids agy does not accept). With no
	// opinion available, accept the slug and let the CLI produce the real error.
	models := a.configuredModels()
	if len(models) == 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		models = a.discoverModelsFromCLI(ctx)
	}
	if len(models) == 0 {
		return nil
	}
	names := make([]string, 0, len(models))
	for _, m := range models {
		names = append(names, m.Name)
	}
	if modelInCatalog(models, model) {
		return nil
	}
	return fmt.Errorf("unknown model %q (agy models reports: %s)", model, strings.Join(names, ", "))
}

// StartSessionWithModel resumes one conversation with a model override. The
// engine only accepts a session-scoped `/model` or `/agent <type> <model>`
// choice when the agent implements this interface; with ModelSwitcher alone the
// override would be stored and silently dropped at spawn.
func (a *Agent) StartSessionWithModel(ctx context.Context, sessionID, model string) (core.AgentSession, error) {
	return a.startSession(ctx, sessionID, strings.TrimSpace(model), "")
}

func (a *Agent) startSession(ctx context.Context, sessionID, modelOverride, effortOverride string) (core.AgentSession, error) {
	a.mu.Lock()
	model := a.model
	effort := a.effort
	mode := a.mode
	cmd := a.cmd
	extraArgs := append([]string{}, a.cliExtraArgs...)
	workDir := a.workDir
	timeout := a.timeout
	extraEnv := append([]string(nil), a.configEnv...)
	extraEnv = append(extraEnv, a.providerEnvLocked()...)
	extraEnv = append(extraEnv, a.sessionEnv...)
	providerModel := ""
	if a.activeIdx >= 0 && a.activeIdx < len(a.providers) {
		providerModel = a.providers[a.activeIdx].Model
	}
	model = effectiveSessionModel(model, providerModel, modelOverride)
	if effortOverride != "" {
		effort = effortOverride
	}
	a.mu.Unlock()

	if supportsAgyACP(ctx, cmd, extraArgs, workDir, extraEnv) {
		return newAgyACPSession(ctx, cmd, extraArgs, workDir, model, effort, mode, sessionID, extraEnv, timeout, 0)
	}
	sess, err := newAntigravitySession(ctx, cmd, extraArgs, workDir, model, mode, sessionID, extraEnv, timeout)
	if err != nil {
		return nil, err
	}
	sess.effort = effort
	return sess, nil
}

// effectiveSessionModel resolves which model a session starts on: an explicit
// per-session choice wins, then the active provider's model, then the configured
// `model` (empty means "whatever the CLI's plan defaults to").
func effectiveSessionModel(configured, providerModel, override string) string {
	if override = strings.TrimSpace(override); override != "" {
		return override
	}
	if providerModel = strings.TrimSpace(providerModel); providerModel != "" {
		return providerModel
	}
	return strings.TrimSpace(configured)
}

func (a *Agent) ListSessions(_ context.Context) ([]core.AgentSessionInfo, error) {
	return listAntigravitySessions(a.workDir)
}

func (a *Agent) DeleteSession(_ context.Context, sessionID string) error {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("antigravity: cannot determine home dir: %w", err)
	}
	chatsDir := filepath.Join(homeDir, ".gemini", "tmp", antigravityProjectSlug(a.workDir), "chats")
	entries, err := os.ReadDir(chatsDir)
	if err != nil {
		return fmt.Errorf("session file not found: %s", sessionID)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}
		fpath := filepath.Join(chatsDir, entry.Name())
		file, err := os.Open(fpath)
		if err != nil {
			continue
		}

		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		if scanner.Scan() {
			var sf struct {
				SessionID string `json:"sessionId"`
			}
			if json.Unmarshal([]byte(scanner.Text()), &sf) == nil && sf.SessionID == sessionID {
				_ = file.Close()
				return os.Remove(fpath)
			}
		}
		if err := scanner.Err(); err != nil {
			_ = file.Close()
			continue
		}
		_ = file.Close()
	}
	return fmt.Errorf("session file not found: %s", sessionID)
}

func (a *Agent) Stop() error { return nil }

func (a *Agent) SetMode(mode string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mode = normalizeMode(mode)
	slog.Info("antigravity: mode changed", "mode", a.mode)
}

func (a *Agent) GetMode() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mode
}

func (a *Agent) PermissionModes() []core.PermissionModeInfo {
	return []core.PermissionModeInfo{
		{Key: "default", Name: "Default", NameZh: "默认", Desc: "Ask for approval through cc-connect on each tool use", DescZh: "每次工具调用都通过 cc-connect 请求确认"},
		{Key: "yolo", Name: "YOLO", NameZh: "全自动", Desc: "Auto-approve all tool calls", DescZh: "自动批准所有工具调用"},
		{Key: "plan", Name: "Plan", NameZh: "规划模式", Desc: "Read-only plan mode in sandbox", DescZh: "只读沙箱规划模式"},
	}
}

// normalizeEffort maps a configured value onto agy's effort vocabulary. `max` is
// refused by agy on every model, so it degrades to the highest supported level
// instead of failing every turn.
func normalizeEffort(raw any) string {
	value, _ := raw.(string)
	value = strings.ToLower(strings.TrimSpace(value))
	switch value {
	case "", "low", "medium", "high", "xhigh":
		return value
	case "max", "extra", "extra-high", "extrahigh", "highest":
		return "xhigh"
	case "minimal", "min", "none", "off":
		return "low"
	default:
		slog.Warn("antigravity: unknown reasoning_effort, ignoring", "value", value)
		return ""
	}
}

// modelInCatalog reports whether the requested slug is one the CLI advertises.
// `agy models` lists effort-suffixed slugs (gemini-4-neon-high) while the CLI
// also accepts the base slug paired with --effort, so a base match counts.
func modelInCatalog(models []core.ModelOption, model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	for _, m := range models {
		name := strings.ToLower(strings.TrimSpace(m.Name))
		if name == model {
			return true
		}
		for _, effort := range []string{"low", "medium", "high", "xhigh"} {
			if strings.TrimSuffix(name, "-"+effort) == model {
				return true
			}
		}
	}
	return false
}

// ── ReasoningEffortSwitcher ─────────────────────────────────────
//
// agy takes the level at process start (`--effort`, or `thought_level` over
// ACP), and a conversation is resumed by id, so a change survives by
// re-creating the session with the same conversation id.
//
// `max` is omitted deliberately: agy refuses it on every model.

func (a *Agent) SetReasoningEffort(effort string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.effort = strings.ToLower(strings.TrimSpace(effort))
	slog.Info("antigravity: reasoning effort changed", "effort", a.effort)
}

func (a *Agent) GetReasoningEffort() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.effort
}

func (a *Agent) AvailableReasoningEfforts() []string {
	return []string{"low", "medium", "high", "xhigh"}
}

// PreservesSessionOnReasoningEffortChange: agy resumes a conversation by id, so
// the engine may keep it when only the effort level changes.
func (a *Agent) PreservesSessionOnReasoningEffortChange() bool { return true }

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

func (a *Agent) CompressCommand() string { return "" }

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
		slog.Info("antigravity: provider cleared")
		return true
	}
	for i, p := range a.providers {
		if p.Name == name {
			a.activeIdx = i
			a.discoveredModels = nil
			slog.Info("antigravity: provider switched", "provider", name)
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

func antigravityProjectSlug(workDir string) string {
	abs, err := filepath.Abs(workDir)
	if err != nil {
		abs = workDir
	}

	homeDir, err := os.UserHomeDir()
	if err != nil {
		return slugify(filepath.Base(abs))
	}

	data, err := os.ReadFile(filepath.Join(homeDir, ".gemini", "projects.json"))
	if err == nil {
		var registry struct {
			Projects map[string]string `json:"projects"`
		}
		if json.Unmarshal(data, &registry) == nil {
			normalized := filepath.Clean(abs)
			if slug, ok := registry.Projects[normalized]; ok {
				return slug
			}
		}
	}

	return slugify(filepath.Base(abs))
}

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

type sessionFile struct {
	SessionID   string    `json:"sessionId"`
	ProjectHash string    `json:"projectHash"`
	StartTime   time.Time `json:"startTime"`
	LastUpdated time.Time `json:"lastUpdated"`
	Kind        string    `json:"kind"`
}

type sessionMessagePart struct {
	Text string `json:"text"`
}

type sessionLine struct {
	Type    string               `json:"type"` // "user", "assistant"
	Content []sessionMessagePart `json:"content"`
	Set     *struct {
		LastUpdated time.Time `json:"lastUpdated"`
	} `json:"$set"`
}

func listAntigravitySessions(workDir string) ([]core.AgentSessionInfo, error) {
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("antigravity: cannot determine home dir: %w", err)
	}

	slug := antigravityProjectSlug(workDir)
	chatsDir := filepath.Join(homeDir, ".gemini", "tmp", slug, "chats")

	entries, err := os.ReadDir(chatsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("antigravity: read chats dir: %w", err)
	}

	var sessions []core.AgentSessionInfo
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}

		fpath := filepath.Join(chatsDir, entry.Name())
		file, err := os.Open(fpath)
		if err != nil {
			continue
		}

		var sf sessionFile
		var summary string
		msgCount := 0
		hasUserMsg := false

		scanner := bufio.NewScanner(file)
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		lineNum := 0
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}

			if lineNum == 0 {
				if err := json.Unmarshal([]byte(line), &sf); err != nil || sf.SessionID == "" {
					break
				}
				lineNum++
				continue
			}

			var sl sessionLine
			if json.Unmarshal([]byte(line), &sl) == nil {
				if sl.Set != nil && !sl.Set.LastUpdated.IsZero() {
					sf.LastUpdated = sl.Set.LastUpdated
				} else if sl.Type != "" {
					msgCount++
					if sl.Type == "user" {
						hasUserMsg = true
						if summary == "" && len(sl.Content) > 0 {
							text := strings.TrimSpace(sl.Content[0].Text)
							for _, chunk := range strings.Split(text, "\n") {
								chunk = strings.TrimSpace(chunk)
								if chunk != "" {
									summary = chunk
									break
								}
							}
						}
					}
				}
			}
			lineNum++
		}
		if err := scanner.Err(); err != nil {
			_ = file.Close()
			continue
		}
		_ = file.Close()

		if sf.SessionID == "" || sf.Kind == "subagent" || !hasUserMsg {
			continue
		}

		if summary == "" {
			summary = sf.SessionID
		}
		if utf8.RuneCountInString(summary) > 60 {
			summary = string([]rune(summary)[:60]) + "..."
		}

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
