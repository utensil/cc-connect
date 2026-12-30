package zulip

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// newTestPlatform builds a Platform bound to a test HTTP server.
func newTestPlatform(t *testing.T, serverURL string, opts map[string]any) *Platform {
	t.Helper()
	o := map[string]any{
		"url":     serverURL,
		"email":   "bot@example.com",
		"api_key": "test-key",
	}
	for k, v := range opts {
		o[k] = v
	}
	created, err := New(o)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	p, ok := created.(*Platform)
	if !ok {
		t.Fatalf("New() returned %T, want *Platform", created)
	}
	return p
}

// Zulip has no typing indicator, so reaction acks are the default.
func TestNew_AckDefaultsToReactions(t *testing.T) {
	p := newTestPlatform(t, "http://127.0.0.1:1", nil)
	if p.ackStyle != "reaction" || p.steerAckEmoji != "compass" || p.queueAckEmoji != "hourglass" {
		t.Fatalf("ack defaults = (%q, %q, %q), want (reaction, compass, hourglass)",
			p.ackStyle, p.steerAckEmoji, p.queueAckEmoji)
	}
}

func TestNew_AckOptionsOverrideDefaults(t *testing.T) {
	p := newTestPlatform(t, "http://127.0.0.1:1", map[string]any{
		"ack_style":       "message",
		"steer_ack_emoji": "check",
		"queue_ack_emoji": "tada",
	})
	if p.ackStyle != "message" || p.steerAckEmoji != "check" || p.queueAckEmoji != "tada" {
		t.Fatalf("ack overrides = (%q, %q, %q), want (message, check, tada)",
			p.ackStyle, p.steerAckEmoji, p.queueAckEmoji)
	}
	// An explicit empty value keeps the documented default rather than disabling acks.
	if q := newTestPlatform(t, "http://127.0.0.1:1", map[string]any{"ack_style": ""}); q.ackStyle != "reaction" {
		t.Fatalf("ack_style=\"\" gave %q, want reaction", q.ackStyle)
	}
}

// A typo must fail fast instead of silently keeping reactions (Discord parity).
func TestNew_RejectsInvalidAckStyle(t *testing.T) {
	_, err := New(map[string]any{
		"url":       "http://127.0.0.1:1",
		"email":     "bot@example.com",
		"api_key":   "test-key",
		"ack_style": "embed",
	})
	if err == nil || !strings.Contains(err.Error(), "invalid ack_style") {
		t.Fatalf("New() error = %v, want invalid ack_style", err)
	}
}

// Direct messages use the same reaction path, addressed by the DM message id.
func TestAcknowledgeMessage_PrivateContextUsesMessageID(t *testing.T) {
	var mu sync.Mutex
	var method, path, body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		method, path, body = r.Method, r.URL.Path, r.PostForm.Encode()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"success"}`))
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	rc := replyContext{kind: "private", dmTo: "tester@example.com", messageID: 42}
	if !p.AcknowledgeMessage(rc, core.MessageAckQueued) {
		t.Fatal("AcknowledgeMessage(queued, DM) = false, want handled")
	}
	mu.Lock()
	gotMethod, gotPath, gotBody := method, path, body
	mu.Unlock()
	if gotMethod != http.MethodPost || gotPath != "/api/v1/messages/42/reactions" {
		t.Fatalf("DM reaction request = %s %s", gotMethod, gotPath)
	}
	if !strings.Contains(gotBody, "emoji_name=hourglass") {
		t.Fatalf("DM reaction payload = %q", gotBody)
	}
}

// Regression: an expired Zulip event queue must be recognised so the poll loop re-registers.
// The old check searched the error text for "BAD_EVENT_QUEUE_ID", but apiCallRaw only embedded the
// human-readable msg, so the queue was retried forever and Zulip inbound stayed dead until a
// restart.
func TestIsQueueGone(t *testing.T) {
	coded := &zulipAPIError{Status: http.StatusBadRequest, Code: "BAD_EVENT_QUEUE_ID", Msg: "Bad Request: Bad event queue ID: 7addfd0b"}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"typed code", coded, true},
		{"wrapped typed code", fmt.Errorf("zulip GET /events: %w", coded), true},
		{"plain 400 without code", &zulipAPIError{Status: http.StatusBadRequest, Msg: "Bad Request: Bad event queue ID: x"}, true},
		{"400 with unrelated code", &zulipAPIError{Status: http.StatusBadRequest, Code: "BAD_REQUEST", Msg: "Malformed request"}, false},
		{"server error", &zulipAPIError{Status: http.StatusInternalServerError, Code: "INTERNAL_ERROR", Msg: "boom"}, false},
		{"text-only fallback", errors.New("zulip GET /events: 400 400 Bad Request: Bad event queue ID: abc"), true},
		{"unrelated error", errors.New("zulip GET /events: dial tcp: no route to host"), false},
	}
	for _, c := range cases {
		if got := isQueueGone(c.err); got != c.want {
			t.Errorf("isQueueGone(%s) = %v, want %v", c.name, got, c.want)
		}
	}
}

// End-to-end regression for the same bug: the platform must expose Zulip's machine-readable code
// (not just its msg text) so the poll loop can act on it.
func TestAPICall_ExposesZulipErrorCode(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"result":"error","code":"BAD_EVENT_QUEUE_ID","msg":"Bad event queue ID: 7addfd0b-08e4-46d7-ba94-c4d023f58d42"}`))
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	err := p.apiCall(context.Background(), http.MethodGet, "/events?queue_id=7addfd0b", nil, nil)
	if err == nil {
		t.Fatal("apiCall() error = nil, want a Zulip API error")
	}
	var apiErr *zulipAPIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error %v does not carry a *zulipAPIError", err)
	}
	if apiErr.Code != "BAD_EVENT_QUEUE_ID" {
		t.Fatalf("exposed code = %q, want BAD_EVENT_QUEUE_ID", apiErr.Code)
	}
	if !isQueueGone(err) {
		t.Fatal("isQueueGone() = false for an expired queue; the poll loop would retry it forever")
	}
}

// Regression: a steered/queued acknowledgement must be delivered as a reaction on the user's
// own message (the Discord behaviour) rather than the localized "Guidance sent..." text.
func TestAcknowledgeMessage_PostsConfiguredReaction(t *testing.T) {
	var mu sync.Mutex
	var method, path, body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		method, path, body = r.Method, r.URL.Path, r.PostForm.Encode()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"success","msg":""}`))
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	rc := replyContext{kind: "stream", stream: "tasks", topic: "demo", messageID: 1000001}

	if !p.AcknowledgeMessage(rc, core.MessageAckSteered) {
		t.Fatal("AcknowledgeMessage(steered) = false, want handled by reaction")
	}
	mu.Lock()
	gotMethod, gotPath, gotBody := method, path, body
	mu.Unlock()
	if gotMethod != http.MethodPost || gotPath != "/api/v1/messages/1000001/reactions" {
		t.Fatalf("reaction request = %s %s, want POST /api/v1/messages/1000001/reactions", gotMethod, gotPath)
	}
	if !strings.Contains(gotBody, "emoji_name=compass") {
		t.Fatalf("steered payload = %q, want emoji_name=compass", gotBody)
	}

	// Pointer reply contexts (as the engine can pass them) must work too.
	if !p.AcknowledgeMessage(&rc, core.MessageAckQueued) {
		t.Fatal("AcknowledgeMessage(queued, *replyContext) = false, want handled")
	}
	mu.Lock()
	gotBody = body
	mu.Unlock()
	if !strings.Contains(gotBody, "emoji_name=hourglass") {
		t.Fatalf("queued payload = %q, want emoji_name=hourglass", gotBody)
	}
}

// Regression: a slow realm used to time out the bounded steer reaction call and then make the
// engine post "✅ Guidance sent to the current task." right after the reaction landed, so a
// steering message also produced a new text message. A timed-out reaction is a slow realm, not a
// rejection: acknowledge it without the text fallback.
func TestAcknowledgeMessage_SlowRealmDoesNotFallBackToText(t *testing.T) {
	restore := ackReactionTimeout
	ackReactionTimeout = 50 * time.Millisecond
	t.Cleanup(func() { ackReactionTimeout = restore })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	rc := replyContext{kind: "stream", stream: "tasks", topic: "demo", messageID: 1000001}
	if !p.AcknowledgeMessage(rc, core.MessageAckSteered) {
		t.Fatal("a reaction that timed out on a slow realm must not fall back to the text reply")
	}
}

// Every unsupported or failing case must return false so the engine keeps its text fallback.
func TestAcknowledgeMessage_FallsBackToText(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"result":"error","msg":"Emoji does not exist"}`, http.StatusBadRequest)
	}))
	defer server.Close()
	rc := replyContext{kind: "stream", stream: "tasks", topic: "demo", messageID: 1000001}

	if p := newTestPlatform(t, server.URL, map[string]any{"ack_style": "message"}); p.AcknowledgeMessage(rc, core.MessageAckSteered) {
		t.Fatal("ack_style=message must not handle the acknowledgement")
	}
	if p := newTestPlatform(t, server.URL, nil); p.AcknowledgeMessage(replyContext{kind: "stream"}, core.MessageAckSteered) {
		t.Fatal("a reply context without a message id must not handle the acknowledgement")
	}
	if p := newTestPlatform(t, server.URL, nil); p.AcknowledgeMessage(rc, core.MessageAckKind("unknown")) {
		t.Fatal("an unknown ack kind must not be handled")
	}
	if p := newTestPlatform(t, server.URL, nil); p.AcknowledgeMessage("not-a-reply-context", core.MessageAckSteered) {
		t.Fatal("a foreign reply context must not be handled")
	}
	if p := newTestPlatform(t, server.URL, nil); p.AcknowledgeMessage(rc, core.MessageAckSteered) {
		t.Fatal("a rejected reaction must fall back to text")
	}
}

// Regression: the inbound Zulip message id used to be dropped, so the engine logged an empty
// msg_id (and any id-keyed behaviour was blind). It must reach core.Message and the configured
// inbound ack reaction must still be posted.
func TestProcessMessage_SetsMessageIDAndInboundReaction(t *testing.T) {
	reactions := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if strings.HasSuffix(r.URL.Path, "/reactions") {
			select {
			case reactions <- r.URL.Path + " emoji_name=" + r.PostForm.Get("emoji_name"):
			default:
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"success"}`))
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, map[string]any{
		"streams":      []any{"tasks"},
		"ack_reaction": "eyes",
	})
	p.botFullName.Store("Test Bot")

	var got *core.Message
	p.handler = func(_ core.Platform, m *core.Message) { got = m }

	p.processMessage(context.Background(), &zulipMessage{
		ID:               1000001,
		SenderID:         1001,
		SenderEmail:      "tester@example.com",
		SenderFullName:   "Test User",
		Content:          "@**Test Bot** ack test",
		Type:             "stream",
		Subject:          "demo",
		DisplayRecipient: json.RawMessage(`"tasks"`),
	})

	if got == nil {
		t.Fatal("message handler was not called")
	}
	if got.MessageID != "1000001" {
		t.Fatalf("core.Message.MessageID = %q, want %q", got.MessageID, "1000001")
	}
	select {
	case reaction := <-reactions:
		if !strings.HasSuffix(reaction, "emoji_name=eyes") {
			t.Fatalf("inbound ack reaction = %q, want emoji_name=eyes", reaction)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("inbound ack reaction was not posted")
	}
}

// Regression: a steering message used to be acknowledged twice — the generic
// inbound ack_reaction (eyes) plus the steer reaction (compass). The engine's
// steer/queue reaction claims the message inside the handler, so processMessage
// must skip the generic ack reaction and the user sees only the steer emoji.
func TestProcessMessage_SteerAckReplacesInboundReaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind core.MessageAckKind
		want string
	}{
		{"steered", core.MessageAckSteered, "compass"},
		{"queued", core.MessageAckQueued, "hourglass"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reactions := make(chan string, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				if strings.HasSuffix(r.URL.Path, "/reactions") {
					select {
					case reactions <- r.PostForm.Get("emoji_name"):
					default:
					}
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"result":"success"}`))
			}))
			defer server.Close()

			p := newTestPlatform(t, server.URL, map[string]any{
				"streams":      []any{"tasks"},
				"ack_reaction": "eyes",
			})
			p.botFullName.Store("Test Bot")
			p.handler = func(_ core.Platform, m *core.Message) {
				// The engine acknowledges a busy-session follow-up inline, before the
				// handler returns.
				if !p.AcknowledgeMessage(m.ReplyCtx, tc.kind) {
					t.Errorf("AcknowledgeMessage(%s) = false", tc.kind)
				}
			}

			p.processMessage(context.Background(), &zulipMessage{
				ID:               1000001,
				SenderID:         1001,
				SenderEmail:      "tester@example.com",
				SenderFullName:   "Test User",
				Content:          "@**Test Bot** steer this",
				Type:             "stream",
				Subject:          "demo",
				DisplayRecipient: json.RawMessage(`"tasks"`),
			})

			select {
			case got := <-reactions:
				if got != tc.want {
					t.Fatalf("first reaction = %q, want %q", got, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("steer/queue reaction %q was not posted", tc.want)
			}
			// The generic inbound ack must not follow: the message already carries its
			// steer/queue reaction.
			select {
			case extra := <-reactions:
				t.Fatalf("unexpected extra reaction %q; a steered message must show only %q", extra, tc.want)
			case <-time.After(200 * time.Millisecond):
			}
			if _, ok := p.ackReplaced.Load(int64(1000001)); ok {
				t.Fatal("ackReplaced mark was not consumed")
			}
		})
	}
}

// A mention must be removed in every rendered form, otherwise the content does
// not start with "/" and slash commands are dispatched to the agent as prompts.
func TestStripBotMention(t *testing.T) {
	const bot = "Test Bot"
	// The exact content Zulip delivered for the 2026-09-21 09:25 turn: the
	// id-qualified mention form used to survive as "Test Bot|4242** …"
	// (53 bytes), so `/model gpt-5.6-luna max` ran as a prompt.
	const idMention = "@**" + bot + "|4242** /model gpt-5.6-luna max"

	tests := []struct {
		name    string
		bot     string
		content string
		want    string
	}{
		{"plain command", bot, "@**" + bot + "** /model gpt-5.6-luna max", "/model gpt-5.6-luna max"},
		{"silent command", bot, "@_**" + bot + "** /model gpt-5.6-luna max", "/model gpt-5.6-luna max"},
		{"id-qualified command", bot, idMention, "/model gpt-5.6-luna max"},
		{"silent id-qualified command", bot, "@_**" + bot + "|4242** /model gpt-5.6-luna max", "/model gpt-5.6-luna max"},
		{"no separator space", bot, "@**" + bot + "|4242**/model gpt-5.6-luna", "/model gpt-5.6-luna"},
		{"mention only", bot, "@**" + bot + "**", ""},
		{"id-qualified mention only", bot, "@**" + bot + "|4242**", ""},
		{"mid-message mention", bot, "please @**" + bot + "** run the suite", "please run the suite"},
		{"digression after mention", bot, "@**" + bot + "**\n\nwhat changed?", "what changed?"},
		{"other user untouched", bot, "@**Someone Else** /model gpt-5.6-luna", "@**Someone Else** /model gpt-5.6-luna"},
		// The mention must be anchored to Zulip's grammar: text that merely
		// follows the bot's name is not part of a mention of this bot.
		{"name-extending user untouched", bot, "@**" + bot + " Extra** /model gpt-5.6-luna", "@**" + bot + " Extra** /model gpt-5.6-luna"},
		{"later own mention still stripped", bot, "@**" + bot + " Extra** hi @**" + bot + "** /model x", "@**" + bot + " Extra** hi /model x"},
		{"bare prefix before code fence untouched", bot, "```\n@**" + bot + "\n```\nand **bold** after", "```\n@**" + bot + "\n```\nand **bold** after"},
		{"id segment without closing untouched", bot, "@**" + bot + "| and **bold**", "@**" + bot + "| and **bold**"},
		{"later bold stays after mention", bot, "@**" + bot + "|4242** **bold**", "**bold**"},
		{"mentioned twice", bot, "@**" + bot + "** ping @**" + bot + "|7** again", "ping again"},
		{"malformed mention untouched", bot, "@**" + bot, "@**" + bot},
		{"empty bot name only trims", "", "  /model gpt-5.6-luna  ", "/model gpt-5.6-luna"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stripBotMention(tt.content, tt.bot); got != tt.want {
				t.Fatalf("stripBotMention(%q) = %q, want %q", tt.content, got, tt.want)
			}
		})
	}
}

// isMentioned must agree with stripBotMention about the id-qualified mention
// form, since chatmode=oncall drops stream messages that fail this check.
func TestIsMentioned(t *testing.T) {
	const bot = "Test Bot"
	p := newTestPlatform(t, "http://127.0.0.1:1", nil)
	p.botFullName.Store(bot)

	mentioned := []string{
		"@**" + bot + "** hello",
		"@**" + bot + "|4242** /model gpt-5.6-luna max",
	}
	for _, c := range mentioned {
		if !p.isMentioned(c) {
			t.Errorf("isMentioned(%q) = false, want true", c)
		}
	}
	// Observed behaviour rather than asserted intent: a Zulip silent mention
	// suppresses notification and isMentioned does not treat it as a trigger, so
	// under the default chatmode=oncall a silent mention gets no reply at all.
	// stripBotMention still removes it from a turn started for another reason;
	// whether a silent mention should trigger is a product decision left alone
	// here.
	notTriggering := []string{
		"@_**" + bot + "** hello",
		"@**Someone Else** hello",
	}
	for _, c := range notTriggering {
		if p.isMentioned(c) {
			t.Errorf("isMentioned(%q) = true, want false", c)
		}
	}
}

// The user-visible contract, exercised through the real inbound path: a
// mentioned slash command must reach the engine as a command. The content below
// is a byte-exact capture of the id-qualified form, which used to be handed to the agent as
// "Test Bot|4242** /model gpt-5.6-luna max" (content_len=53).
func TestProcessMessage_StripsIdQualifiedMentionBeforeDispatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"success"}`))
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, map[string]any{"streams": []any{"tasks"}})
	p.botFullName.Store("Test Bot")

	var got *core.Message
	p.handler = func(_ core.Platform, m *core.Message) { got = m }

	p.processMessage(context.Background(), &zulipMessage{
		ID:               1000002,
		SenderID:         1001,
		SenderEmail:      "tester@example.com",
		SenderFullName:   "Test User",
		Content:          "@**Test Bot|4242** /model gpt-5.6-luna max",
		Type:             "stream",
		Subject:          "demo",
		DisplayRecipient: json.RawMessage(`"tasks"`),
	})

	if got == nil {
		t.Fatal("message handler was not called (mention not recognised?)")
	}
	if got.Content != "/model gpt-5.6-luna max" {
		t.Fatalf("core.Message.Content = %q, want %q", got.Content, "/model gpt-5.6-luna max")
	}
}

// The engine updates the streaming card on every streamed chunk, so without a
// throttle a Zulip turn PATCHes the message per token. Updates are coalesced to
// one write per cardUpdateMinInterval; Finalize always writes.
func TestStreamingCard_ThrottlesRapidUpdates(t *testing.T) {
	var mu sync.Mutex
	posts, patches := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		switch r.Method {
		case http.MethodPost:
			posts++
		case http.MethodPatch:
			patches++
		}
		mu.Unlock()
		_, _ = fmt.Fprint(w, `{"result":"success","id":4242,"msg":""}`)
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	card, err := p.CreateStreamingCard(context.Background(), replyContext{
		kind: "stream", stream: "tasks", topic: "demo",
	})
	if err != nil {
		t.Fatalf("CreateStreamingCard() error = %v", err)
	}

	ctx := context.Background()
	if err := card.Update(ctx, "first body"); err != nil { // initial POST
		t.Fatalf("Update(first) error = %v", err)
	}
	for _, body := range []string{"second body", "third body"} {
		if err := card.Update(ctx, body); err != nil { // inside the window: coalesced
			t.Fatalf("Update(%q) error = %v", body, err)
		}
	}
	mu.Lock()
	gotPosts, gotPatches := posts, patches
	mu.Unlock()
	if gotPosts != 1 || gotPatches != 0 {
		t.Fatalf("rapid updates = %d POST / %d PATCH, want 1 / 0", gotPosts, gotPatches)
	}

	// The final body must land even though the throttle window is still open.
	if err := card.Finalize(ctx, "final body"); err != nil {
		t.Fatalf("Finalize() error = %v", err)
	}
	mu.Lock()
	gotPosts, gotPatches = posts, patches
	mu.Unlock()
	if gotPosts != 1 || gotPatches != 1 {
		t.Fatalf("after Finalize = %d POST / %d PATCH, want 1 / 1", gotPosts, gotPatches)
	}
}

// Repeated identical bodies never produce a request, throttle or not.
func TestStreamingCard_SkipsIdenticalBodies(t *testing.T) {
	var mu sync.Mutex
	patches := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			mu.Lock()
			patches++
			mu.Unlock()
		}
		_, _ = fmt.Fprint(w, `{"result":"success","id":4242,"msg":""}`)
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	card, err := p.CreateStreamingCard(context.Background(), replyContext{kind: "stream", stream: "tasks", topic: "t"})
	if err != nil {
		t.Fatalf("CreateStreamingCard() error = %v", err)
	}
	ctx := context.Background()
	if err := card.Finalize(ctx, "same body"); err != nil {
		t.Fatalf("Finalize(first) error = %v", err)
	}
	if err := card.Finalize(ctx, "same body"); err != nil {
		t.Fatalf("Finalize(same) error = %v", err)
	}
	mu.Lock()
	got := patches
	mu.Unlock()
	if got != 0 {
		t.Fatalf("identical finalize bodies produced %d PATCH, want 0", got)
	}
}

// Long streaming-card content must never be sent as one >10000-character
// Zulip message (which Zulip silently rewrites with "[message truncated]").
// It is split into <=cardMaxChars chunks: the first message is edited in place,
// continuation chunks post as follow-up messages, and a shrink deletes unused
// continuations.
func TestStreamingCard_SplitsLongContentAcrossMessages(t *testing.T) {
	var mu sync.Mutex
	nextID := int64(100)
	bodies := map[int64]string{}
	posts := 0
	patches := 0
	var deleted []int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		content := r.Form.Get("content")
		switch r.Method {
		case http.MethodPost:
			mu.Lock()
			posts++
			id := nextID
			nextID++
			bodies[id] = content
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"result":"success","id":%d,"msg":""}`, id)
		case http.MethodPatch:
			idText := strings.TrimPrefix(r.URL.Path, "/api/v1/messages/")
			var id int64
			_, _ = fmt.Sscanf(idText, "%d", &id)
			mu.Lock()
			patches++
			bodies[id] = content
			mu.Unlock()
			_, _ = fmt.Fprint(w, `{"result":"success","msg":""}`)
		case http.MethodDelete:
			idText := strings.TrimPrefix(r.URL.Path, "/api/v1/messages/")
			var id int64
			_, _ = fmt.Sscanf(idText, "%d", &id)
			mu.Lock()
			deleted = append(deleted, id)
			delete(bodies, id)
			mu.Unlock()
			_, _ = fmt.Fprint(w, `{"result":"success","msg":""}`)
		default:
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, nil)
	card, err := p.CreateStreamingCard(context.Background(), replyContext{kind: "stream", stream: "tasks", topic: "demo"})
	if err != nil {
		t.Fatalf("CreateStreamingCard() error = %v", err)
	}
	ctx := context.Background()
	if err := card.Update(ctx, "intro"); err != nil {
		t.Fatalf("Update(intro) error = %v", err)
	}

	var long strings.Builder
	for i := 0; i < 1200; i++ {
		fmt.Fprintf(&long, "line %04d: lorem ipsum dolor sit amet\n", i)
	}
	longBody := long.String() + "\nFINAL_SENTINEL"
	if got := len([]rune(longBody)); got <= 2*cardMaxChars {
		t.Fatalf("test body only %d runes; want > 2*cardMaxChars", got)
	}

	// Bypass the 3s throttle for the mid-stream Update.
	zcard := card.(*zulipStreamingCard)
	zcard.mu.Lock()
	zcard.lastUpdate = time.Now().Add(-time.Minute)
	zcard.mu.Unlock()
	if err := card.Update(ctx, longBody); err != nil {
		t.Fatalf("Update(long) error = %v", err)
	}
	mu.Lock()
	gotPosts := posts
	gotBodies := make([]string, 0, len(bodies))
	for _, b := range bodies {
		gotBodies = append(gotBodies, b)
	}
	mu.Unlock()
	if gotPosts < 2 {
		t.Fatalf("long card content made %d POSTs, want at least 2", gotPosts)
	}
	wantChunks := len(core.SplitMessageCodeFenceAware(longBody, cardMaxChars))
	if gotPosts != wantChunks {
		t.Fatalf("long card content made %d POSTs, want one per chunk (%d)", gotPosts, wantChunks)
	}
	for _, b := range gotBodies {
		if n := len([]rune(b)); n > cardMaxChars {
			t.Fatalf("streamed chunk has %d runes, want <= %d", n, cardMaxChars)
		}
		if strings.Contains(b, "[message truncated]") {
			t.Fatalf("streamed chunk was truncated by Zulip: %q", b[:80])
		}
	}

	// Per-chunk dedup: growing the tail edits only the last chunk and must not
	// re-PATCH stable earlier chunks or create new messages.
	updatedBody := longBody + "\nextra tail line"
	zcard.mu.Lock()
	zcard.lastUpdate = time.Now().Add(-time.Minute)
	zcard.mu.Unlock()
	mu.Lock()
	postsBefore, patchesBefore := posts, patches
	mu.Unlock()
	if err := card.Update(ctx, updatedBody); err != nil {
		t.Fatalf("Update(updated) error = %v", err)
	}
	mu.Lock()
	postsAfter, patchesAfter := posts, patches
	mu.Unlock()
	if postsAfter != postsBefore {
		t.Fatalf("tail growth POSTed %d new messages, want 0", postsAfter-postsBefore)
	}
	if patchesAfter-patchesBefore != 1 {
		t.Fatalf("tail growth made %d PATCHes, want 1 (only the last chunk)", patchesAfter-patchesBefore)
	}

	// Finalize must land the sentinel in the final chunk without exceeding the limit.
	if err := card.Finalize(ctx, updatedBody); err != nil {
		t.Fatalf("Finalize(long) error = %v", err)
	}
	mu.Lock()
	foundSentinel := false
	for _, b := range bodies {
		if n := len([]rune(b)); n > cardMaxChars {
			t.Fatalf("final chunk has %d runes, want <= %d", n, cardMaxChars)
		}
		if strings.Contains(b, "FINAL_SENTINEL") {
			foundSentinel = true
		}
	}
	mu.Unlock()
	if !foundSentinel {
		t.Fatal("final chunk with sentinel was not written")
	}

	// A final rewrite shorter than the earlier chunk count must delete the
	// leftover continuation messages.
	if err := card.Finalize(ctx, "short final"); err != nil {
		t.Fatalf("Finalize(short) error = %v", err)
	}
	mu.Lock()
	left := len(bodies)
	deletedCount := len(deleted)
	finalBody := bodies[100]
	mu.Unlock()
	if left != 1 || finalBody != "short final" || deletedCount != wantChunks-1 {
		t.Fatalf("shrink result = %d messages, %d deleted, body=%q; want 1 message, %d deleted",
			left, deletedCount, finalBody, wantChunks-1)
	}
}

// Regression: a poll loop can stop completing /events round-trips without returning an
// error. Recovery must be in-process — abort the wedged request so the loop reconnects and
// catches up — never a process exit that kills hours-long agent turns. Fresh progress and a
// busy handler must not abort anything.
func TestPollStallWatchAbortsStalledRequestInProcess(t *testing.T) {
	restoreCheck, restoreAfter := pollStallCheckInterval, pollStallAfter
	pollStallCheckInterval = 5 * time.Millisecond
	pollStallAfter = 200 * time.Millisecond
	t.Cleanup(func() {
		pollStallCheckInterval, pollStallAfter = restoreCheck, restoreAfter
	})

	p := newTestPlatform(t, "http://127.0.0.1:1", nil)
	aborted := make(chan struct{})
	var abortOnce sync.Once
	p.setPollAttemptCancel(func() {
		abortOnce.Do(func() {
			p.clearPollAttemptCancel()
			close(aborted)
		})
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.pollStallWatch(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Fresh progress: the watchdog must not touch the in-flight request.
	p.pollBeat.Store(time.Now().UnixNano())
	time.Sleep(50 * time.Millisecond)
	select {
	case <-aborted:
		t.Fatal("aborted a fresh poll attempt")
	default:
	}

	// Stale beat while a handler runs: handled messages are not a poll stall, and the busy
	// tick refreshes the beat so clearing the flag does not abort instantly.
	p.pollHandling.Store(true)
	p.pollBeat.Store(time.Now().Add(-time.Minute).UnixNano())
	time.Sleep(50 * time.Millisecond)
	select {
	case <-aborted:
		t.Fatal("aborted while a handler held the poll loop")
	default:
	}
	p.pollHandling.Store(false)
	time.Sleep(50 * time.Millisecond)
	select {
	case <-aborted:
		t.Fatal("beat was not refreshed while the handler held the loop")
	default:
	}

	// Idle with a stale beat: the watchdog aborts the in-flight request so the loop can
	// reconnect in-process.
	select {
	case <-aborted:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled poll request was not aborted")
	}
}

// Regression: a re-registered event queue starts at "now", so messages sent while the queue
// was broken used to be lost silently. catchUpMessages must replay everything after
// lastMessageID in the allowed streams in global id order (ids interleave across streams),
// and a second pass must not duplicate anything.
func TestCatchUpMessagesReplaysMissedMessages(t *testing.T) {
	var mu sync.Mutex
	var queries []string
	now := time.Now().Unix()
	page := func(stream string, ids ...int64) string {
		var b strings.Builder
		b.WriteString(`{"result":"success","messages":[`)
		for i, id := range ids {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, `{"id":%d,"sender_id":1001,"sender_email":"tester@example.com","sender_full_name":"Test User","content":"@**Test Bot** %s %d","timestamp":%d,"type":"stream","subject":"demo","display_recipient":%q}`,
				id, stream, id, now, stream)
		}
		b.WriteString(`]}`)
		return b.String()
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v1/users/me/subscriptions"):
			_, _ = w.Write([]byte(`{"result":"success","subscriptions":[{"name":"tasks"},{"name":"other"},{"name":"ignored"}]}`))
		case strings.HasPrefix(r.URL.Path, "/api/v1/messages"):
			mu.Lock()
			queries = append(queries, r.URL.RawQuery)
			mu.Unlock()
			switch {
			case strings.Contains(r.URL.RawQuery, "tasks"):
				_, _ = w.Write([]byte(page("tasks", 103, 105)))
			case strings.Contains(r.URL.RawQuery, "other"):
				_, _ = w.Write([]byte(page("other", 102, 104)))
			default:
				_, _ = w.Write([]byte(`{"result":"success","messages":[]}`))
			}
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"result":"success"}`))
		}
	}))
	defer server.Close()

	p := newTestPlatform(t, server.URL, map[string]any{"streams": []any{"tasks", "other"}})
	p.botFullName.Store("Test Bot")
	var handled []string
	p.handler = func(_ core.Platform, m *core.Message) {
		handled = append(handled, m.Content)
	}
	p.lastMessageID.Store(101)

	p.catchUpMessages(context.Background())
	want := []string{"other 102", "tasks 103", "other 104", "tasks 105"}
	if strings.Join(handled, ",") != strings.Join(want, ",") {
		t.Fatalf("catch-up handled %q, want %q", handled, want)
	}
	if got := p.lastMessageID.Load(); got != 105 {
		t.Fatalf("lastMessageID = %d, want 105", got)
	}
	mu.Lock()
	gotQueries := append([]string(nil), queries...)
	mu.Unlock()
	if len(gotQueries) != 2 {
		t.Fatalf("fetched %d streams, want the two allowed ones: %q", len(gotQueries), gotQueries)
	}
	for _, q := range gotQueries {
		if !strings.Contains(q, "anchor=101") {
			t.Fatalf("catch-up query %q lacks anchor=101", q)
		}
		if !strings.Contains(q, "operator%22%3A%22stream") {
			t.Fatalf("catch-up query %q does not use the stream narrow operator", q)
		}
	}

	// A second pass (server still returns the same pages) must not replay anything.
	p.catchUpMessages(context.Background())
	if len(handled) != 4 {
		t.Fatalf("second catch-up replayed messages: %q", handled)
	}
}
