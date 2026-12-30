// Package zulip implements the core.Platform interface for Zulip.
//
// Design summary:
//   - Inbound events arrive via Zulip's REST event queue: POST /register,
//     then a long-poll loop on GET /events. See
//     https://zulip.com/api/register-queue and /api/get-events.
//   - Outbound messages use POST /messages (stream+topic or private DM) and
//     PATCH /messages/{id} for streaming-preview edits.
//   - SessionKey scoping mirrors the Discord platform:
//     thread_isolation=true (default)  ->  zulip:stream:{stream}:{topic}
//     thread_isolation=false            ->  zulip:stream:{stream}:{topic}:{user_id}
//     DMs                              ->  zulip:dm:{sender_email}
//     Topics ARE Zulip's thread primitive; treating topic as the isolation key
//     matches operator expectations and lines up with cc-connect's Discord
//     thread_isolation semantics.
//   - Group chatmode:
//     "oncall" (default) - only messages that mention the bot trigger a turn
//     "all"              - every stream message triggers a turn
//     DMs always trigger a turn (subject to dm_policy + allow_from).
package zulip

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func init() {
	core.RegisterPlatform("zulip", New)
}

// ── Config ───────────────────────────────────────────────────────────────────

type Platform struct {
	baseURL     string
	email       string
	apiKey      string
	authHeader  string
	allowFrom   string   // comma-separated sender emails or "*"
	streams     []string // allowlist of stream names; ["*"] = all
	streamsAll  bool
	dmPolicy    string // "open" | "allowlist" | "closed"
	chatmode    string // "oncall" | "all" — for stream messages
	ackReaction string // emoji name for inbound ack (empty = disabled)
	// AGENT-NOTE: reaction-based acknowledgements. Zulip has no typing indicator, so with
	// ack_style="reaction" the engine's routine steer/queue acknowledgements are delivered as a
	// reaction on the user's message (see AcknowledgeMessage) instead of a text reply. Emoji
	// values are Zulip emoji NAMES (sent as `emoji_name`), e.g. compass/hourglass/check/eyes.
	ackStyle        string // "reaction" (default) | "message"
	steerAckEmoji   string // emoji name for MessageAckSteered
	queueAckEmoji   string // emoji name for MessageAckQueued
	threadIsolation bool
	// ackReplaced holds inbound message ids that already got their steer/queue reaction from
	// AcknowledgeMessage. processMessage consumes the mark and skips the generic ack_reaction,
	// so a steering message shows only the steer emoji instead of eyes + compass.
	ackReplaced sync.Map
	http        *http.Client

	handler core.MessageHandler
	cancel  context.CancelFunc

	// Filled in Start() after fetching /users/me.
	botUserID   atomic.Int64
	botEmail    atomic.Value // string
	botFullName atomic.Value // string

	// pollBeat is the unix-nano time of the last completed /events round-trip (or queue
	// registration) and pollHandling is true while the loop is inside message handling. The
	// stall watchdog reads both: a poll request that stops making progress without returning
	// an error would otherwise leave the bot "running" but deaf.
	pollBeat     atomic.Int64
	pollHandling atomic.Bool
	// pollAttemptCancel cancels the /events request currently in flight, so the stall
	// watchdog can abort a wedged long-poll in-process (the loop then reconnects and catches
	// up missed messages without restarting the process, which would kill running turns).
	pollAttemptMu     sync.Mutex
	pollAttemptCancel context.CancelFunc
	// lastMessageID is the highest Zulip message id dispatched to the handler. After a queue
	// is re-registered, messages newer than this are fetched from the messages API so a
	// steering message sent while the queue was broken is not lost.
	lastMessageID atomic.Int64
}

// Poll-stall watchdog bounds: a healthy long-poll returns at least every ~90 s (the
// server-side queue timeout set in registerQueue). pollStallAfter sits between that and the
// 120 s HTTP client timeout, so a wedged request is aborted by the watchdog before the client
// timeout would drop it (and the loop then reconnects at once instead of backing off).
var (
	pollStallCheckInterval = 30 * time.Second
	pollStallAfter         = 110 * time.Second
)

func New(opts map[string]any) (core.Platform, error) {
	baseURL, _ := opts["url"].(string)
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, errors.New("zulip: url is required")
	}
	email, _ := opts["email"].(string)
	apiKey, _ := opts["api_key"].(string)
	if apiKey == "" {
		// Accept the openclaw-plugin spelling too so config copy-paste works.
		apiKey, _ = opts["apiKey"].(string)
	}
	if email == "" || apiKey == "" {
		return nil, errors.New("zulip: email and api_key are required")
	}

	allowFrom, _ := opts["allow_from"].(string)
	dmPolicy, _ := opts["dm_policy"].(string)
	if dmPolicy == "" {
		dmPolicy = "open"
	}
	chatmode, _ := opts["chatmode"].(string)
	if chatmode == "" {
		chatmode = "oncall"
	}
	ackReaction, _ := opts["ack_reaction"].(string)

	// Reaction-style acknowledgements (steer/queue), mirroring the Discord platform's
	// ack_style/steer_ack_emoji/queue_ack_emoji options. Defaults are Zulip-valid emoji names.
	ackStyle := "reaction"
	if v, ok := opts["ack_style"].(string); ok {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "", "reaction":
			ackStyle = "reaction"
		case "message":
			ackStyle = "message"
		default:
			// Fail fast like the Discord platform: a typo must not silently keep reactions
			// where the operator expected the localized text acknowledgement.
			return nil, fmt.Errorf("zulip: invalid ack_style %q (want reaction or message)", v)
		}
	}
	steerAckEmoji := "compass"
	if v, ok := opts["steer_ack_emoji"].(string); ok && strings.TrimSpace(v) != "" {
		steerAckEmoji = strings.TrimSpace(v)
	}
	queueAckEmoji := "hourglass"
	if v, ok := opts["queue_ack_emoji"].(string); ok && strings.TrimSpace(v) != "" {
		queueAckEmoji = strings.TrimSpace(v)
	}

	threadIso := true
	if v, ok := opts["thread_isolation"].(bool); ok {
		threadIso = v
	}

	var streams []string
	streamsAll := false
	if raw, ok := opts["streams"].([]any); ok {
		for _, s := range raw {
			if str, ok := s.(string); ok && str != "" {
				if str == "*" {
					streamsAll = true
				}
				streams = append(streams, str)
			}
		}
	}
	if len(streams) == 0 {
		streamsAll = true
	}

	auth := base64.StdEncoding.EncodeToString([]byte(email + ":" + apiKey))

	// Long-poll uses a 90s server timeout by default (see registerQueue()),
	// so give the client a comfortable margin.
	client := &http.Client{Timeout: 120 * time.Second}

	if proxyURL, _ := opts["proxy"].(string); proxyURL != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return nil, fmt.Errorf("zulip: invalid proxy URL %q: %w", proxyURL, err)
		}
		if user, _ := opts["proxy_username"].(string); user != "" {
			pass, _ := opts["proxy_password"].(string)
			u.User = url.UserPassword(user, pass)
		}
		client.Transport = &http.Transport{Proxy: http.ProxyURL(u)}
	}

	return &Platform{
		baseURL:         baseURL,
		email:           email,
		apiKey:          apiKey,
		authHeader:      auth,
		allowFrom:       allowFrom,
		streams:         streams,
		streamsAll:      streamsAll,
		dmPolicy:        dmPolicy,
		chatmode:        chatmode,
		ackReaction:     ackReaction,
		ackStyle:        ackStyle,
		steerAckEmoji:   steerAckEmoji,
		queueAckEmoji:   queueAckEmoji,
		threadIsolation: threadIso,
		http:            client,
	}, nil
}

func (p *Platform) Name() string { return "zulip" }

// ── REST helpers ─────────────────────────────────────────────────────────────

// apiCall issues a request against /api/v1<path>. If body is non-nil it is
// encoded as application/x-www-form-urlencoded. The response body is JSON-
// decoded into out. A non-2xx response is returned as an error whose text
// includes any msg field from the Zulip payload.
// zulipAPIError is a non-2xx Zulip response. Code carries Zulip's machine-readable error code
// (for example BAD_EVENT_QUEUE_ID), which is stable across releases and translations, unlike the
// human-readable Msg.
type zulipAPIError struct {
	Status int
	Code   string
	Msg    string
}

func (e *zulipAPIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%d: %s: %s", e.Status, e.Code, e.Msg)
	}
	return fmt.Sprintf("%d: %s", e.Status, e.Msg)
}

// isQueueGone reports whether an /events failure means the event queue no longer exists and the
// caller must drop it and register a new one.
//
// Regression note: the previous check looked for "BAD_EVENT_QUEUE_ID" inside the error text, but
// apiCallRaw only put Zulip's human-readable msg there ("Bad event queue ID: …"), so an expired
// queue retried forever with a one-minute backoff and Zulip inbound stayed dead until a restart.
// The machine-readable code is now carried in a typed error; the text check remains only as a
// fallback for responses that carry no code. Verified against a live realm: an unknown queue
// returns 400 with code "BAD_EVENT_QUEUE_ID" and msg "Bad event queue ID: <id>".
func isQueueGone(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *zulipAPIError
	if errors.As(err, &apiErr) && apiErr.Code == "BAD_EVENT_QUEUE_ID" {
		return true
	}
	// A blanket "any 400 means the queue is gone" rule was rejected in review: a 400 caused by
	// anything else would make the poll loop re-register in a tight cycle.
	msg := err.Error()
	return strings.Contains(msg, "BAD_EVENT_QUEUE_ID") || strings.Contains(msg, "Bad event queue ID")
}

func (p *Platform) apiCall(ctx context.Context, method, path string, body url.Values, out any) error {
	return p.apiCallRaw(ctx, method, path, body, out, "")
}

func (p *Platform) apiCallRaw(ctx context.Context, method, path string, body url.Values, out any, contentType string) error {
	full := p.baseURL + "/api/v1" + path
	var reader io.Reader
	if body != nil {
		reader = strings.NewReader(body.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, full, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Basic "+p.authHeader)
	if body != nil {
		if contentType == "" {
			contentType = "application/x-www-form-urlencoded"
		}
		req.Header.Set("Content-Type", contentType)
	}
	res, err := p.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode/100 != 2 {
		var errPayload struct {
			Result string `json:"result"`
			Msg    string `json:"msg"`
			Code   string `json:"code"`
		}
		_ = json.Unmarshal(raw, &errPayload)
		msg := errPayload.Msg
		if msg == "" {
			msg = strings.TrimSpace(string(raw))
		}
		// Keep the historical text shape (method, path, status) while exposing the
		// machine-readable code to callers through errors.As.
		return fmt.Errorf("zulip %s %s: %w", method, path, &zulipAPIError{
			Status: res.StatusCode,
			Code:   errPayload.Code,
			Msg:    fmt.Sprintf("%s: %s", res.Status, msg),
		})
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("zulip %s %s: decode: %w", method, path, err)
		}
	}
	return nil
}

type meResponse struct {
	Result   string `json:"result"`
	Msg      string `json:"msg"`
	UserID   int64  `json:"user_id"`
	Email    string `json:"email"`
	FullName string `json:"full_name"`
}

type registerResponse struct {
	Result      string `json:"result"`
	Msg         string `json:"msg"`
	QueueID     string `json:"queue_id"`
	LastEventID int64  `json:"last_event_id"`
}

type eventsResponse struct {
	Result string  `json:"result"`
	Msg    string  `json:"msg"`
	Code   string  `json:"code"`
	Events []event `json:"events"`
}

type event struct {
	ID      int64         `json:"id"`
	Type    string        `json:"type"`
	Message *zulipMessage `json:"message,omitempty"`
}

type zulipMessage struct {
	ID             int64  `json:"id"`
	SenderID       int64  `json:"sender_id"`
	SenderEmail    string `json:"sender_email"`
	SenderFullName string `json:"sender_full_name"`
	Content        string `json:"content"`
	Timestamp      int64  `json:"timestamp"`
	Type           string `json:"type"` // "stream" | "private"
	StreamID       int64  `json:"stream_id"`
	Subject        string `json:"subject"`
	// display_recipient is a string for streams and an array for DMs; we
	// only need the stream case, so decode into a raw json.RawMessage and
	// pull the string out manually.
	DisplayRecipient json.RawMessage `json:"display_recipient"`
}

type sendResponse struct {
	Result string `json:"result"`
	Msg    string `json:"msg"`
	ID     int64  `json:"id"`
}

func (p *Platform) fetchMe(ctx context.Context) (userID int64, email, fullName string, err error) {
	var r meResponse
	if err = p.apiCall(ctx, http.MethodGet, "/users/me", nil, &r); err != nil {
		return
	}
	return r.UserID, r.Email, r.FullName, nil
}

func (p *Platform) registerQueue(ctx context.Context) (queueID string, lastEventID int64, err error) {
	body := url.Values{}
	body.Set("event_types", `["message"]`)
	body.Set("event_queue_longpoll_timeout_seconds", "90")
	var r registerResponse
	if err = p.apiCall(ctx, http.MethodPost, "/register", body, &r); err != nil {
		return
	}
	return r.QueueID, r.LastEventID, nil
}

func (p *Platform) getEvents(ctx context.Context, queueID string, lastEventID int64) ([]event, error) {
	q := url.Values{}
	q.Set("queue_id", queueID)
	q.Set("last_event_id", strconv.FormatInt(lastEventID, 10))
	q.Set("dont_block", "false")
	var r eventsResponse
	if err := p.apiCall(ctx, http.MethodGet, "/events?"+q.Encode(), nil, &r); err != nil {
		return nil, err
	}
	return r.Events, nil
}

func (p *Platform) deleteQueue(ctx context.Context, queueID string) {
	if queueID == "" {
		return
	}
	q := url.Values{}
	q.Set("queue_id", queueID)
	_ = p.apiCall(ctx, http.MethodDelete, "/events?"+q.Encode(), nil, nil)
}

func (p *Platform) sendStreamMessage(ctx context.Context, stream, topic, content string) (int64, error) {
	body := url.Values{}
	body.Set("type", "stream")
	body.Set("to", stream)
	body.Set("topic", topic)
	body.Set("content", content)
	var r sendResponse
	if err := p.apiCall(ctx, http.MethodPost, "/messages", body, &r); err != nil {
		return 0, err
	}
	return r.ID, nil
}

func (p *Platform) sendPrivateMessage(ctx context.Context, toEmail, content string) (int64, error) {
	body := url.Values{}
	body.Set("type", "private")
	// Zulip accepts a JSON array of recipients here.
	body.Set("to", `["`+toEmail+`"]`)
	body.Set("content", content)
	var r sendResponse
	if err := p.apiCall(ctx, http.MethodPost, "/messages", body, &r); err != nil {
		return 0, err
	}
	return r.ID, nil
}

func (p *Platform) editMessage(ctx context.Context, id int64, content string) error {
	body := url.Values{}
	body.Set("content", content)
	return p.apiCall(ctx, http.MethodPatch, "/messages/"+strconv.FormatInt(id, 10), body, nil)
}

func (p *Platform) deleteMessage(ctx context.Context, id int64) error {
	return p.apiCall(ctx, http.MethodDelete, "/messages/"+strconv.FormatInt(id, 10), nil, nil)
}

func (p *Platform) addReaction(ctx context.Context, id int64, emojiName string) error {
	body := url.Values{}
	body.Set("emoji_name", emojiName)
	return p.apiCall(ctx, http.MethodPost, "/messages/"+strconv.FormatInt(id, 10)+"/reactions", body, nil)
}

// ackReactionTimeout bounds the inline reaction request that acknowledges a steered or queued
// message. The engine waits for it before the turn proceeds, so it stays short; a timeout is
// treated as a slow realm (the request is on the wire), not as a rejected emoji.
var ackReactionTimeout = 2 * time.Second

// AcknowledgeMessage implements core.MessageAcknowledger. With ack_style="reaction" the
// engine's routine steer/queue acknowledgement is delivered as a reaction on the user's
// message instead of a localized text reply, matching the Discord platform's behaviour.
// Returning false preserves the engine's text fallback (e.g. when the emoji name is not
// valid on the realm, the message is too old to react to, or a cron job reconstructs a
// reply context without a message id).
func (p *Platform) AcknowledgeMessage(replyCtx any, kind core.MessageAckKind) bool {
	if p.ackStyle != "reaction" {
		return false
	}
	var rc replyContext
	switch v := replyCtx.(type) {
	case replyContext:
		rc = v
	case *replyContext:
		if v == nil {
			return false
		}
		rc = *v
	default:
		return false
	}
	if rc.messageID == 0 {
		return false
	}
	var emoji string
	switch kind {
	case core.MessageAckSteered:
		emoji = p.steerAckEmoji
	case core.MessageAckQueued:
		emoji = p.queueAckEmoji
	default:
		return false
	}
	if emoji == "" {
		return false
	}
	// The engine calls this inline while accepting the user's message, before the turn starts,
	// so the wait is bounded tightly: a slow realm delays the turn by at most ackReactionTimeout.
	ctx, cancel := context.WithTimeout(context.Background(), ackReactionTimeout)
	defer cancel()
	if err := p.addReaction(ctx, rc.messageID, emoji); err != nil {
		if !errors.Is(err, context.DeadlineExceeded) {
			slog.Debug("zulip: ack reaction failed", "kind", string(kind), "emoji", emoji, "error", err)
			return false
		}
		// The realm was slow rather than the emoji rejected: the request is already on the wire
		// and the reaction usually lands a moment later. Report the message as acknowledged so
		// the engine does not post a redundant text fallback right after the emoji appears.
		slog.Info("zulip: ack reaction timed out; treating as acknowledged", "kind", string(kind), "emoji", emoji)
	}
	if p.ackReaction != "" {
		p.ackReplaced.Store(rc.messageID, struct{}{})
	}
	return true
}

// uploadFile posts a file to /user_uploads and returns the resulting url,
// which can then be embedded into a Zulip message body as
//
//	[filename](/user_uploads/...)
//
// to render as an inline attachment.
func (p *Platform) uploadFile(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	var buf strings.Builder
	writer := multipart.NewWriter(&stringWriter{&buf})
	part, err := writer.CreateFormFile("file", filepath.Base(path))
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(part, f); err != nil {
		return "", err
	}
	if err := writer.Close(); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/api/v1/user_uploads",
		strings.NewReader(buf.String()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Basic "+p.authHeader)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	res, err := p.http.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode/100 != 2 {
		return "", fmt.Errorf("zulip upload: %d %s: %s", res.StatusCode, res.Status, string(raw))
	}
	var parsed struct {
		Result string `json:"result"`
		Msg    string `json:"msg"`
		URI    string `json:"uri"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", err
	}
	if parsed.URI == "" {
		return "", errors.New("zulip upload: missing uri")
	}
	if strings.HasPrefix(parsed.URI, "/") {
		return p.baseURL + parsed.URI, nil
	}
	return parsed.URI, nil
}

// stringWriter is a tiny io.Writer over strings.Builder so we can hand a
// multipart body to multipart.NewWriter.
type stringWriter struct{ b *strings.Builder }

func (s *stringWriter) Write(p []byte) (int, error) { return s.b.Write(p) }

// ── Reply context ────────────────────────────────────────────────────────────

// replyContext carries whatever the outbound-side needs to Reply/Send to the
// same conversation the inbound message came from.
type replyContext struct {
	kind   string // "stream" | "private"
	stream string
	topic  string
	dmTo   string // email of the DM peer (for kind="private")
	// messageID is the inbound Zulip message id. Required by AcknowledgeMessage so routine
	// steer/queue acknowledgements can be delivered as a reaction on the user's own message.
	messageID int64
}

// ── Lifecycle ───────────────────────────────────────────────────────────────

func (p *Platform) Start(handler core.MessageHandler) error {
	p.handler = handler
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel

	userID, email, fullName, err := p.fetchMe(ctx)
	if err != nil {
		cancel()
		// Start has no retry, and a failed start leaves the process with no poll loop and therefore
		// no watchdog: exit for the supervisor instead of returning an error the caller would turn
		// into a fast restart loop anyway.
		core.ExitPlatformDown("zulip", fmt.Sprintf("startup: /users/me failed: %v", err), 0)
		return fmt.Errorf("zulip: /users/me failed: %w", err)
	}
	p.botUserID.Store(userID)
	p.botEmail.Store(email)
	p.botFullName.Store(fullName)
	slog.Info("zulip: connected", "bot", fullName, "email", email, "user_id", userID)

	p.pollBeat.Store(time.Now().UnixNano())
	go p.pollLoop(ctx)
	go p.pollStallWatch(ctx)
	return nil
}

// pollStallWatch aborts a /events request that stops making progress without returning an
// error. Recovery is in-process: cancelling the request makes getEvents return, and the loop
// re-registers the queue and catches up messages missed in the gap (catchUpMessages). The
// engine and any long-running agent turns keep running: exiting the process here (the
// supervisor-restart path) would kill hours-long turns that still need steering messages.
func (p *Platform) pollStallWatch(ctx context.Context) {
	ticker := time.NewTicker(pollStallCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			last := p.pollBeat.Load()
			if last == 0 {
				continue
			}
			if p.pollHandling.Load() {
				// A handler holding the poll loop is not a poll stall: keep the beat fresh so
				// the first tick after it returns does not abort a healthy retry.
				p.pollBeat.Store(now.UnixNano())
				continue
			}
			idle := now.Sub(time.Unix(0, last))
			if idle <= pollStallAfter {
				continue
			}
			if p.abortPollAttempt() {
				slog.Warn("zulip: /events poll stalled; aborting the request to reconnect in-process",
					"stalled_for", idle.Round(time.Second))
				p.pollBeat.Store(now.UnixNano())
			}
		}
	}
}

func (p *Platform) setPollAttemptCancel(cancel context.CancelFunc) {
	p.pollAttemptMu.Lock()
	p.pollAttemptCancel = cancel
	p.pollAttemptMu.Unlock()
}

func (p *Platform) clearPollAttemptCancel() {
	p.pollAttemptMu.Lock()
	p.pollAttemptCancel = nil
	p.pollAttemptMu.Unlock()
}

func (p *Platform) abortPollAttempt() bool {
	p.pollAttemptMu.Lock()
	cancel := p.pollAttemptCancel
	p.pollAttemptMu.Unlock()
	if cancel == nil {
		return false
	}
	cancel()
	return true
}

func (p *Platform) pollLoop(ctx context.Context) {
	var queueID string
	var lastEventID int64 = -1
	backoff := time.Second
	consecutiveEventsFailures := 0
	catchUpNeeded := false
	const maxBackoff = 60 * time.Second
	// After this many consecutive /events failures the platform is deaf to Zulip inbound, which
	// used to stay silent in the log; surface it once at ERROR so it cannot go unnoticed.
	const eventsFailureEscalationThreshold = 3

	defer func() {
		if queueID != "" {
			// Best-effort cleanup with a fresh context in case ctx is
			// already cancelled.
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			p.deleteQueue(cleanupCtx, queueID)
			cancel()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if queueID == "" {
			id, lastID, err := p.registerQueue(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("zulip: /register failed", "error", err, "backoff", backoff)
				sleepCtx(ctx, backoff)
				backoff = min(backoff*2, maxBackoff)
				continue
			}
			queueID = id
			lastEventID = lastID
			backoff = time.Second
			p.pollBeat.Store(time.Now().UnixNano())
			slog.Info("zulip: event queue registered", "queue_id", queueID)
			if catchUpNeeded {
				p.catchUpMessages(ctx)
				catchUpNeeded = false
			}
		}

		p.pollBeat.Store(time.Now().UnixNano())
		attemptCtx, cancelAttempt := context.WithCancel(ctx)
		p.setPollAttemptCancel(cancelAttempt)
		events, err := p.getEvents(attemptCtx, queueID, lastEventID)
		p.clearPollAttemptCancel()
		cancelAttempt()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if isQueueGone(err) || errors.Is(err, context.Canceled) {
				// The queue is gone (or the stall watchdog aborted a wedged request): drop it,
				// register a fresh one and catch up the messages that arrived in the gap. Only
				// this path drops the queue — a plain timeout keeps the queue, which still
				// holds the events queued while the request was in flight.
				queueID = ""
				catchUpNeeded = true
				if errors.Is(err, context.Canceled) {
					slog.Warn("zulip: /events request aborted; reconnecting")
					continue
				}
				slog.Warn("zulip: event queue rejected, re-registering", "error", err)
				sleepCtx(ctx, time.Second)
				continue
			}
			consecutiveEventsFailures++
			if consecutiveEventsFailures == eventsFailureEscalationThreshold {
				slog.Error("zulip: /events failing repeatedly — Zulip inbound is deaf until it recovers",
					"error", err, "consecutive_failures", consecutiveEventsFailures, "backoff", backoff)
			}
			slog.Warn("zulip: /events failed", "error", err, "backoff", backoff)
			sleepCtx(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = time.Second
		consecutiveEventsFailures = 0
		p.pollBeat.Store(time.Now().UnixNano())

		p.pollHandling.Store(true)
		for _, ev := range events {
			if ev.ID > lastEventID {
				lastEventID = ev.ID
			}
			if ev.Type != "message" || ev.Message == nil {
				continue
			}
			if id := ev.Message.ID; id > 0 {
				if id <= p.lastMessageID.Load() {
					continue // already replayed by catch-up
				}
				p.lastMessageID.Store(id)
			}
			p.processMessage(ctx, ev.Message)
		}
		p.pollHandling.Store(false)
	}
}

// catchUpMessages replays messages that arrived while the event queue was broken. A
// re-registered queue starts at "now", so a steering message sent during the gap would
// otherwise be lost; fetch everything after the last dispatched message id in the streams
// the bot may receive from and feed it through the normal handler path.
func (p *Platform) catchUpMessages(ctx context.Context) {
	anchor := p.lastMessageID.Load()
	if anchor <= 0 {
		return // nothing handled yet: there is no gap to fill
	}
	var subs struct {
		Subscriptions []struct {
			Name string `json:"name"`
		} `json:"subscriptions"`
	}
	if err := p.apiCall(ctx, http.MethodGet, "/users/me/subscriptions", nil, &subs); err != nil {
		slog.Warn("zulip: catch-up subscriptions failed", "error", err)
		return
	}
	// Zulip message ids are realm-wide, so messages from different streams interleave.
	// Collect every allowed stream first and dispatch in global id order: dispatching stream
	// by stream would let a later stream's lower ids look "already handled".
	var missed []zulipMessage
	seen := make(map[int64]struct{})
	for _, sub := range subs.Subscriptions {
		if sub.Name == "" || !p.streamAllowed(sub.Name) {
			continue
		}
		for _, m := range p.fetchStreamMessages(ctx, sub.Name, anchor) {
			if m.ID <= anchor {
				continue
			}
			if _, dup := seen[m.ID]; dup {
				continue
			}
			seen[m.ID] = struct{}{}
			missed = append(missed, m)
		}
	}
	sort.Slice(missed, func(i, j int) bool { return missed[i].ID < missed[j].ID })
	p.pollHandling.Store(true)
	for i := range missed {
		m := missed[i]
		if m.ID <= p.lastMessageID.Load() {
			continue
		}
		p.lastMessageID.Store(m.ID)
		p.processMessage(ctx, &m)
	}
	p.pollHandling.Store(false)
}

// fetchStreamMessages pages through one stream's messages newer than anchor, oldest first.
func (p *Platform) fetchStreamMessages(ctx context.Context, stream string, anchor int64) []zulipMessage {
	// `stream:` is the legacy operator accepted by every Zulip version (`channel:` needs 9.0+).
	narrow, err := json.Marshal([]map[string]string{{"operator": "stream", "operand": stream}})
	if err != nil {
		return nil
	}
	const pageSize = 200
	const maxPages = 10
	var out []zulipMessage
	for page := 0; page < maxPages; page++ {
		q := url.Values{}
		q.Set("anchor", strconv.FormatInt(anchor, 10))
		q.Set("num_after", strconv.Itoa(pageSize))
		q.Set("apply_markdown", "false")
		q.Set("narrow", string(narrow))
		var r struct {
			Messages []zulipMessage `json:"messages"`
		}
		if err := p.apiCall(ctx, http.MethodGet, "/messages?"+q.Encode(), nil, &r); err != nil {
			slog.Warn("zulip: catch-up fetch failed", "stream", stream, "error", err)
			return out
		}
		if len(r.Messages) == 0 {
			break
		}
		advanced := false
		for i := range r.Messages {
			m := r.Messages[i]
			if m.ID <= anchor {
				continue
			}
			anchor = m.ID
			advanced = true
			quoted, _ := json.Marshal(stream)
			m.DisplayRecipient = quoted
			out = append(out, m)
		}
		if !advanced || len(r.Messages) < pageSize {
			break
		}
	}
	return out
}

func (p *Platform) processMessage(ctx context.Context, m *zulipMessage) {
	// Skip our own messages so we don't loop on our replies.
	if m.SenderID == p.botUserID.Load() {
		return
	}
	// Ignore stale messages that arrived while the process was down.
	if m.Timestamp > 0 && core.IsOldMessage(time.Unix(m.Timestamp, 0)) {
		return
	}

	isStream := m.Type == "stream" || m.Type == "channel"
	streamName := ""
	if isStream {
		// display_recipient is a plain string for streams.
		var s string
		if err := json.Unmarshal(m.DisplayRecipient, &s); err == nil {
			streamName = s
		}
	}
	topic := m.Subject
	if topic == "" {
		topic = "general"
	}

	// Allow-from check (sender email or "*").
	senderEmail := strings.ToLower(strings.TrimSpace(m.SenderEmail))
	if !core.AllowList(p.allowFrom, senderEmail) {
		slog.Debug("zulip: sender not on allow_from list", "sender", senderEmail)
		return
	}

	if isStream {
		if streamName == "" {
			return
		}
		if !p.streamAllowed(streamName) {
			return
		}
		if p.chatmode == "oncall" && !p.isMentioned(m.Content) {
			return
		}
	} else {
		// DM policy: "closed" always drops; "allowlist" relies on
		// allow_from (already checked above); "open" accepts.
		if p.dmPolicy == "closed" {
			return
		}
	}

	sessionKey := p.buildSessionKey(isStream, streamName, topic, senderEmail, m.SenderID)
	rctx := replyContext{}
	if isStream {
		rctx = replyContext{kind: "stream", stream: streamName, topic: topic, messageID: m.ID}
	} else {
		rctx = replyContext{kind: "private", dmTo: senderEmail, messageID: m.ID}
	}

	content := stripBotMention(m.Content, p.botFullName.Load().(string))

	coreMsg := &core.Message{
		MessageID:  strconv.FormatInt(m.ID, 10),
		SessionKey: sessionKey,
		Platform:   "zulip",
		UserID:     strconv.FormatInt(m.SenderID, 10),
		UserName:   coalesce(m.SenderFullName, senderEmail),
		Content:    content,
		ReplyCtx:   rctx,
	}

	slog.Debug("zulip: message received",
		"session", sessionKey, "sender", senderEmail, "type", m.Type)

	p.handler(p, coreMsg)

	// Ack reaction (best-effort — never blocks the turn). Added after the handler returns so the
	// engine can claim the message with its steer/queue reaction (compass/hourglass) first; a
	// steered or queued message must not also carry the generic inbound ack emoji.
	if p.ackReaction != "" {
		if _, replaced := p.ackReplaced.LoadAndDelete(m.ID); !replaced {
			go func(id int64) {
				bctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := p.addReaction(bctx, id, p.ackReaction); err != nil {
					slog.Debug("zulip: ack reaction failed", "error", err)
				}
			}(m.ID)
		}
	}
}

func (p *Platform) buildSessionKey(isStream bool, stream, topic, senderEmail string, senderID int64) string {
	if !isStream {
		return "zulip:dm:" + senderEmail
	}
	base := "zulip:stream:" + stream + ":" + topic
	if p.threadIsolation {
		return base
	}
	return base + ":" + strconv.FormatInt(senderID, 10)
}

func (p *Platform) streamAllowed(name string) bool {
	if p.streamsAll {
		return true
	}
	for _, s := range p.streams {
		if strings.EqualFold(s, name) {
			return true
		}
	}
	return false
}

func (p *Platform) isMentioned(content string) bool {
	full := strings.ToLower(p.botFullName.Load().(string))
	if full == "" {
		return false
	}
	c := strings.ToLower(content)
	// Zulip renders a mention as @**Full Name** and @**Full Name|user_id**;
	// the id-qualified form is what the events API delivers when the name alone
	// is not unique, so it has to count as a mention here too.
	return strings.Contains(c, "@**"+full+"**") || strings.Contains(c, "@**"+full+"|")
}

// stripBotMention removes this bot's own mention from an inbound message so that
// a mentioned slash command still reaches the engine as a command.
//
// Zulip writes a mention as @**Full Name** (@_**Full Name** when silent) and
// qualifies it with the user id when the name is not unique: @**Full Name|id**.
// The mention must be cut at the closing "**" that follows the name; the opening
// "**" is the first "**" in the span, and stopping there left "Full Name|id**"
// behind, so the content no longer began with "/" and `/model …` was dispatched
// to the agent as a prompt. (AGENT-NOTE: keep the end of a mention anchored to
// Zulip's mention grammar. An unanchored search for the next "**" would swallow
// text that is not part of the mention: a code fence, later bold text, or the
// mention of another user whose name extends this bot's name.)
func stripBotMention(content, botFullName string) string {
	botFullName = strings.TrimSpace(botFullName)
	if botFullName == "" {
		return strings.TrimSpace(content)
	}
	// Mention prefixes in Zulip's grammar. A mention of somebody else whose name
	// starts with this bot's name, e.g. "@**Name Extra**", must not match: this
	// bot's own mention continues with "**", its id-qualified form with "|",
	// and anything else means the mention belongs to another user.
	for _, prefix := range []string{"@**" + botFullName, "@_**" + botFullName} {
		for from := 0; from < len(content); {
			rel := strings.Index(content[from:], prefix)
			if rel < 0 {
				break
			}
			idx := from + rel
			rest := content[idx+len(prefix):]
			end := -1
			switch {
			case strings.HasPrefix(rest, "**"): // @**Full Name**
				end = 0
			case strings.HasPrefix(rest, "|"): // @**Full Name|user_id**
				// The id segment is a single token; requiring that keeps a
				// stray "@**Name|" from eating a later "**".
				if i := strings.IndexAny(rest[1:], " \t\n*"); i > 0 {
					if strings.HasPrefix(rest[1+i:], "**") {
						end = 1 + i
					}
				}
			}
			if end < 0 {
				from = idx + len(prefix) // not this bot's mention — keep looking
				continue
			}
			tail := rest[end+2:]
			// Swallow the separator space so "@**Name|id** /model x" becomes
			// "/model x" and "hi @**Name** there" becomes "hi there".
			if strings.HasPrefix(tail, " ") && (idx == 0 || content[idx-1] == ' ' || content[idx-1] == '\n') {
				tail = tail[1:]
			}
			content = content[:idx] + tail
			from = idx
		}
	}
	return strings.TrimSpace(content)
}

func coalesce(vs ...string) string {
	for _, v := range vs {
		if v != "" {
			return v
		}
	}
	return ""
}

// ── Outbound Platform methods ────────────────────────────────────────────────

// Reply is called for direct replies to an inbound message. Zulip has no
// per-message quote-reply on send, so Reply and Send are behaviourally
// identical.
func (p *Platform) Reply(ctx context.Context, rctx any, content string) error {
	return p.send(ctx, rctx, content)
}

func (p *Platform) Send(ctx context.Context, rctx any, content string) error {
	return p.send(ctx, rctx, content)
}

func (p *Platform) send(ctx context.Context, rctx any, content string) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("zulip: invalid reply context type %T", rctx)
	}
	switch rc.kind {
	case "stream":
		_, err := p.sendStreamMessage(ctx, rc.stream, rc.topic, content)
		return err
	case "private":
		_, err := p.sendPrivateMessage(ctx, rc.dmTo, content)
		return err
	default:
		return fmt.Errorf("zulip: unknown reply context kind %q", rc.kind)
	}
}

// ── Streaming preview (MessageUpdater + optional SendPreviewStart) ──────────

type previewHandle struct {
	messageID int64
}

// SendPreviewStart posts an initial message and returns a handle that
// UpdateMessage can edit in place. Used by progress_style="card".
func (p *Platform) SendPreviewStart(ctx context.Context, rctx any, content string) (any, error) {
	rc, ok := rctx.(replyContext)
	if !ok {
		return nil, fmt.Errorf("zulip: invalid reply context type %T", rctx)
	}
	var id int64
	var err error
	switch rc.kind {
	case "stream":
		id, err = p.sendStreamMessage(ctx, rc.stream, rc.topic, content)
	case "private":
		id, err = p.sendPrivateMessage(ctx, rc.dmTo, content)
	default:
		return nil, fmt.Errorf("zulip: unknown reply context kind %q", rc.kind)
	}
	if err != nil {
		return nil, err
	}
	return &previewHandle{messageID: id}, nil
}

// UpdateMessage edits a previously-sent message identified by a previewHandle.
func (p *Platform) UpdateMessage(ctx context.Context, handle any, content string) error {
	h, ok := handle.(*previewHandle)
	if !ok || h == nil || h.messageID == 0 {
		return fmt.Errorf("zulip: invalid preview handle %T", handle)
	}
	return p.editMessage(ctx, h.messageID, content)
}

// DeletePreviewMessage removes a stale preview so the caller can send a fresh
// one. Zulip's DELETE /messages/{id} succeeds when the message is our own.
func (p *Platform) DeletePreviewMessage(ctx context.Context, handle any) error {
	h, ok := handle.(*previewHandle)
	if !ok || h == nil || h.messageID == 0 {
		return fmt.Errorf("zulip: invalid preview handle %T", handle)
	}
	return p.apiCall(ctx, http.MethodDelete,
		"/messages/"+strconv.FormatInt(h.messageID, 10), nil, nil)
}

// ── StreamingCardPlatform ────────────────────────────────────────────────────
//
// Zulip natively supports message edits (PATCH /messages/{id}) with no
// per-edit visual noise beyond a small "(edited)" marker, so the engine's
// StreamingCard path (see core/engine.go around EventText/EventThinking/
// EventToolUse) works cleanly for us: one initial POST + N PATCHes as
// thinking / tool progress / tool results / answer accumulate into a single
// message body. This is what lets tool-using pi/codex turns render as a
// single edited card instead of splitting into thinking + N tools + N
// results + final answer.
//
// The engine builds the card content string via its own composer and calls
// Update() with the full body each time — implementations do NOT compose;
// they only render the final markdown into a Zulip message.

// zulipStreamingCard implements core.StreamingCard by keeping the streamed
// turn in one or more Zulip messages, each safely below Zulip's hard
// 10000-character message limit. Content is split on Markdown/code-fence
// boundaries (the same 9000-character default used by the zulip-api skill's
// send-verified-message helper): later chunks post as continuation messages,
// earlier chunks keep getting edited in place so the stream stays live across
// the whole turn.
type zulipStreamingCard struct {
	platform   *Platform
	replyCtx   replyContext
	mu         sync.Mutex
	messageIDs []int64   // card messages, one per <= cardMaxChars chunk
	lastChunks []string  // content last written per message (for dedup)
	lastUpdate time.Time // last successful write, for the throttle window
	failed     bool
}

// cardUpdateMinInterval coalesces streaming-card writes. The engine updates the
// card on every streamed chunk, i.e. per token, and a per-token edit stream
// makes the message unreadable in a Zulip client and hammers the realm with
// PATCH requests for no information gain. Slack's implementation uses the same
// 3 s guidance for its own rate limits; Finalize is exempt so the last edit
// always lands.
const cardUpdateMinInterval = 3 * time.Second

// cardMaxChars matches the send-verified-message skill's default 9000 Unicode
// characters, leaving margin below Zulip's hard 10000-character limit. An
// over-limit PATCH/POST is silently truncated by Zulip with
// "[message truncated]"; chunking here prevents that.
const cardMaxChars = 9000

func splitCardContent(content string) []string {
	if content == "" {
		return nil
	}
	return core.SplitMessageCodeFenceAware(content, cardMaxChars)
}

func chunksEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *zulipStreamingCard) sendInitial(ctx context.Context, content string) (int64, error) {
	switch c.replyCtx.kind {
	case "stream":
		return c.platform.sendStreamMessage(ctx, c.replyCtx.stream, c.replyCtx.topic, content)
	case "private":
		return c.platform.sendPrivateMessage(ctx, c.replyCtx.dmTo, content)
	default:
		return 0, fmt.Errorf("zulip streaming card: unknown replyCtx kind %q", c.replyCtx.kind)
	}
}

// Update replaces the card body with `content`. First call POSTs a new
// message; subsequent calls PATCH it, at most once per cardUpdateMinInterval.
// Content longer than cardMaxChars is split into sequential continuation
// messages, each of which is edited like the first so all chunks stay live.
func (c *zulipStreamingCard) Update(ctx context.Context, content string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.update(ctx, content, true)
}

// Finalize renders the final content. Zulip has no separate "final" concept, so
// this is a last Update — except that it ignores the throttle: the final body
// must land even when the turn settles inside the current window (and it posts
// the card when nothing was sent yet). Long final content is split across
// multiple messages so every byte stays below Zulip's message limit.
func (c *zulipStreamingCard) Finalize(ctx context.Context, content string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.update(ctx, content, false)
}

// update posts or PATCHes the card body. Must hold c.mu.
func (c *zulipStreamingCard) update(ctx context.Context, content string, throttle bool) error {
	if c.failed {
		return errors.New("zulip streaming card: previously failed")
	}
	if content == "" {
		return nil
	}
	chunks := splitCardContent(content)
	if len(chunks) == 0 || chunksEqual(chunks, c.lastChunks) {
		return nil
	}
	if throttle && len(c.messageIDs) > 0 && time.Since(c.lastUpdate) < cardUpdateMinInterval {
		// Coalesced: the next tick (or Finalize) carries the newer body.
		return nil
	}
	for i, chunk := range chunks {
		if i < len(c.messageIDs) {
			if i < len(c.lastChunks) && c.lastChunks[i] == chunk {
				continue
			}
			if err := c.platform.editMessage(ctx, c.messageIDs[i], chunk); err != nil {
				c.failed = true
				return err
			}
			c.lastChunks[i] = chunk
			continue
		}
		id, err := c.sendInitial(ctx, chunk)
		if err != nil {
			c.failed = true
			return err
		}
		c.messageIDs = append(c.messageIDs, id)
		c.lastChunks = append(c.lastChunks, chunk)
	}
	if len(chunks) < len(c.messageIDs) {
		// A rewrite (e.g. replaced thinking text) can shrink the card below an
		// earlier chunk count; delete the now-unused continuation messages.
		for i := len(chunks); i < len(c.messageIDs); i++ {
			if err := c.platform.deleteMessage(ctx, c.messageIDs[i]); err != nil {
				slog.Debug("zulip streaming card: failed to delete shrunk overflow message",
					"message_id", c.messageIDs[i], "error", err)
			}
		}
		c.messageIDs = c.messageIDs[:len(chunks)]
		c.lastChunks = c.lastChunks[:len(chunks)]
	}
	c.lastUpdate = time.Now()
	return nil
}

// Failed reports whether an earlier Update returned an error; the engine
// uses this to decide whether to fall back to sending individual messages.
func (c *zulipStreamingCard) Failed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.failed
}

// CreateStreamingCard makes Zulip implement core.StreamingCardPlatform.
// The engine calls this at the start of each turn so that thinking, tool
// progress, and answer text can all be folded into one edited message
// instead of a series of separate posts.
func (p *Platform) CreateStreamingCard(ctx context.Context, replyCtx any) (core.StreamingCard, error) {
	rc, ok := replyCtx.(replyContext)
	if !ok {
		return nil, fmt.Errorf("zulip: invalid reply context type %T", replyCtx)
	}
	return &zulipStreamingCard{platform: p, replyCtx: rc}, nil
}

// ── Session reconstruction (for cron) ────────────────────────────────────────

// ReconstructReplyCtx recovers a replyContext from a stored SessionKey so
// scheduled jobs can post into the originating conversation.
func (p *Platform) ReconstructReplyCtx(sessionKey string) (any, error) {
	if !strings.HasPrefix(sessionKey, "zulip:") {
		return nil, fmt.Errorf("zulip: not a zulip session key %q", sessionKey)
	}
	rest := strings.TrimPrefix(sessionKey, "zulip:")
	switch {
	case strings.HasPrefix(rest, "dm:"):
		return replyContext{kind: "private", dmTo: strings.TrimPrefix(rest, "dm:")}, nil
	case strings.HasPrefix(rest, "stream:"):
		// zulip:stream:<stream>:<topic>[:<user_id>]
		parts := strings.SplitN(strings.TrimPrefix(rest, "stream:"), ":", 3)
		if len(parts) < 2 {
			return nil, fmt.Errorf("zulip: malformed stream session key %q", sessionKey)
		}
		return replyContext{kind: "stream", stream: parts[0], topic: parts[1]}, nil
	default:
		return nil, fmt.Errorf("zulip: unknown session-key scope %q", sessionKey)
	}
}

// ── Stop ─────────────────────────────────────────────────────────────────────

func (p *Platform) Stop() error {
	if p.cancel != nil {
		p.cancel()
	}
	return nil
}

// ── util ────────────────────────────────────────────────────────────────────

func sleepCtx(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
