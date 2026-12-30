# Fork features

This is the source of truth for behavior carried by `utensil/cc-connect` that
differs from the real upstream,
[`chenhg5/cc-connect`](https://github.com/chenhg5/cc-connect). Keep this
ledger current whenever fork-specific behavior is added, removed, or
superseded there.

Every PR that changes user-visible fork behavior must update this file in the
same PR; see `AGENTS.md` → *Fork feature ledger* for the rule, the exemptions,
and the post-merge record, and *Maintenance rules* below for what each entry
must carry. This file is public — sanitise incidents here exactly as in a PR
body (*Public-fork hygiene*).

## Branch policy

- `dev` is this fork's default and product branch.
- `main` is reserved for clean upstream synchronization and must not receive
  fork-only changes.
- The README contains only a short pointer to this file. Keeping the feature
  details here makes upstream README refreshes a small, isolated merge.

## Feature ledger

### Discord reply routing and acknowledgement reactions

Replied `/steer` commands are routed from the user's raw message text. The
quoted message remains agent context through `ExtraContent`. When configured
with `ack_style = "reaction"`, successful steering and accepted busy-message
queueing react to the original Discord message, with localized text as the
fallback if a reaction cannot be added.

- Fork commits: [33145614](https://github.com/utensil/cc-connect/commit/33145614)
  and [bf8d3a5f](https://github.com/utensil/cc-connect/commit/bf8d3a5f), both
  authored by Miro (`@utiberious`).
- Related-fork reference: [`utiberious` a89c8619](https://github.com/utiberious/cc-connect/commit/a89c8619a5d8c1b853f4945c4d4b6eeab42e8246),
  authored by Ulysses Tiberious, has the same combined behavior on that
  fork's `main`.
- Merge status: not cherry-picked. The Discord implementation and docs in
  `dev` already cover it, so merging it would duplicate/conflict with the
  fork's changes.

### Zulip platform (fork-only) and reaction acknowledgements

`platform/zulip` is a **fork-only** platform: it does not exist in the canonical
repository (`chenhg5/cc-connect`), so it must be carried across every rebase. It
uses Zulip's REST event API (`POST /register` plus a long-poll `GET /events`),
replies with `POST /messages`, edits streaming previews with `PATCH
/messages/{id}`, and scopes sessions by topic (`zulip:stream:<stream>:<topic>`
with `thread_isolation = true`; DMs are `zulip:dm:<email>`). `chatmode =
"oncall"` (mention-only) is the default, `dm_policy` gates DMs, and
`ack_reaction` reacts to each inbound message with a Zulip emoji name.

Mention stripping (2026-09-21): `stripBotMention` searched for the closing `**`
from the start of the match, so Zulip's id-qualified form `@**Name|user_id**`
lost only its opening `@**` and left `Name|user_id**` in the content. The
message no longer began with `/`, so a mentioned slash command was dispatched as
a prompt and ran on the project default model. The search now anchors after the
name, so `@**Name**`, `@_**Name**` (silent), `@**Name|id**` and `@_**Name|id**`
all reduce to the bare content. Tests: `TestStripBotMention` and
`TestProcessMessage_StripsIdQualifiedMentionBeforeDispatch`.
- Merge record: [PR #15](https://github.com/utensil/cc-connect/pull/15), merged as
  [bd0b973a](https://github.com/utensil/cc-connect/commit/bd0b973a).

Streaming-card coalescing (2026-11-02): `core` drives `StreamingCard.Update`
from every text, thinking and tool event, and `zulipStreamingCard` only skipped
byte-identical bodies, so each streamed chunk produced a
`PATCH /messages/{id}` — a message refreshing faster than it can be read.
The card now throttles to one POST/PATCH per `cardUpdateMinInterval` (3 s, the
same interval Slack uses): a skipped update is coalesced into the next tick,
`Finalize` bypasses the throttle so the final body always lands, and identical
bodies are still skipped before the throttle check. Tests:
`TestStreamingCard_ThrottlesRapidUpdates` and
`TestStreamingCard_SkipsIdenticalBodies`.
- Merge record: [PR #24](https://github.com/utensil/cc-connect/pull/24), merged as
  [fda65da0](https://github.com/utensil/cc-connect/commit/fda65da0).

Streaming-card size limit (2026-12-30): a Zulip streaming card edited one
message in place with no length guard, so long turn output reached Zulip's hard
10000-character limit and was silently rewritten with `[message truncated]`.
`zulipStreamingCard` now splits every body with the fork's code-fence-aware
splitter at `cardMaxChars = 9000` Unicode characters (the same default as the
`zulip-api` skill's `send-verified-message`): chunk 1 is the edited card
message, later chunks post as continuation messages and keep being edited as
content grows, and shrinking content deletes the now-unused continuation
messages. Every POST/PATCH stays below the limit; short turns are unchanged.
Tests: `TestStreamingCard_SplitsLongContentAcrossMessages`. Trade-offs:
continuation chunks are separate topic messages (they can interleave with other
messages in a busy topic); shrink deletion is best-effort and logs WARN on
failure; a mid-chunk API failure marks the card failed and the engine's
existing fallback resends the full body, which can duplicate chunks already
delivered; the splitter is code-fence aware but not multi-line `$$`-aware (the
`zulip-api` skill already requires single-line `$$formula$$`).

Steering and busy-message acknowledgements are delivered as **reactions**,
matching the Discord behaviour: the platform implements
`core.MessageAcknowledger`, so a steered or queued follow-up reacts on the
user's own message instead of posting the localized
"Guidance sent to the current task." text. Because Zulip has no typing
indicator, `ack_style = "reaction"` is the platform's default; the text reply
remains the fallback when a reaction cannot be added (invalid emoji name, stale
or missing message id, HTTP error). Emoji values are Zulip emoji **names** (sent
as `emoji_name`), not unicode: `steer_ack_emoji = "compass"` and
`queue_ack_emoji = "hourglass"` are the defaults, both verified valid against
the live realm (`hourglass_flowing_sand` and `white_check_mark` do not exist
there).

The same change closes a message-id gap: `processMessage` now sets
`core.Message.MessageID` from the Zulip message id (previously empty, so the
engine logged `msg_id=""` for every Zulip message) and `replyContext` carries
that id for the ack path.

Single ack reaction (2026-12-19): a steering message carried two reactions — the
generic inbound `ack_reaction` (eyes) plus the steer reaction (compass) — because
`processMessage` posted `ack_reaction` before the engine acknowledged the steer.
`AcknowledgeMessage` now marks the message id it reacted to, and `processMessage`
posts `ack_reaction` after the handler returns, skipping it when that mark is
present, so a steered or queued message shows only its steer/queue emoji. A
reaction request that times out on a slow realm is now treated as acknowledged
instead of falling back to the localized "Guidance sent to the current task."
text, which used to appear right after the reaction had already landed; a hard
rejection (invalid emoji name, missing message id, HTTP error) still falls back
to the text. Trade-off: the inbound `ack_reaction` now follows the synchronous part of the
handler, so a blocking command (e.g. a `!` shell pass) shows it after its own output instead of
before. Tests: `TestProcessMessage_SteerAckReplacesInboundReaction` and
`TestAcknowledgeMessage_SlowRealmDoesNotFallBackToText`.

Zulip inbound recovery is **in-process** (2026-12-19; replaces the exit-75
poll-stall watchdog from PR #46). A `/events` long-poll can stall or a queue can
be rejected; recovering by exiting the process (exit 75 → supervisor restart)
killed hours-long agent turns that still needed steering messages. `pollLoop` now
records a beat after every completed round-trip and flags message handling; when
the beat goes stale while no handler is running, the watchdog **aborts the
in-flight request** (per-attempt cancel) instead of marking the platform down, and
the loop re-registers the queue and keeps running — the engine and any running
turn are untouched. A rejected queue (`BAD_EVENT_QUEUE_ID`) or a watchdog-aborted
request drops the queue and re-registers; a plain timeout keeps the queue, which
still holds events queued while the request was in flight. Because a fresh queue
starts at "now", `catchUpMessages` replays what arrived in the gap: it fetches
messages newer than the last handled message id from the REST messages API
(`stream:` narrow) for each allowed subscribed stream, merges them in global id
order (ids interleave across streams) and feeds them through the normal handler
path, with `lastMessageID` skipping duplicates against live events. Fresh progress and a busy handler never abort
anything; a handler blocked indefinitely is deliberately not covered. The Zulip inbound `DownWatch`/exit-75 path is gone (startup `/users/me` failure
still exits for the supervisor). `pollStallAfter` is 110 s (between the 90 s server
long-poll and the 120 s client timeout) so the abort fires before the client timeout.
Catch-up needs a handled message as its anchor: before the first message is handled
there is nothing to replay from. Tests: `TestPollStallWatchAbortsStalledRequestInProcess`,
`TestCatchUpMessagesReplaysMissedMessages`.

Operational precondition (Zulip-side, not code): the bot only receives events
for streams it is **subscribed** to, and it cannot self-subscribe to a private
channel (`Unable to access channel`); a realm admin must add it. While it was
not a member, reactions and replies were rejected and previously failed
silently, because the platform logs send/reaction errors at debug level.

Event-queue recovery (2026-09-21): Zulip garbage-collects idle event queues, and
the poll loop used to retry a rejected queue forever because it searched the
error *text* for the machine code `BAD_EVENT_QUEUE_ID` while `apiCallRaw` only
embedded Zulip's human-readable `msg`. A quiet realm therefore deafened the
Zulip side until a daemon restart. `apiCallRaw` now returns a typed
`zulipAPIError` carrying `code`, `isQueueGone` recognises the code (with the
text as fallback), the loop re-registers with a one-second settle, and three
consecutive `/events` failures are escalated to an ERROR line so an unresponsive
Zulip connection cannot sit silently in the log.

- Pull request: [utensil/cc-connect#12](https://github.com/utensil/cc-connect/pull/12)
  (branch `fix/zulip-reaction-acks`; the ledger intentionally cites the PR and branch rather
  than commit hashes, which churn when the branch is rebased onto `dev`).
  `AcknowledgeMessage` is synchronous with a 2s bound because the engine calls it inline
  before the turn starts; an invalid `ack_style` is rejected at startup, mirroring Discord.
- Upstream status: absent from canonical `chenhg5/cc-connect` (`git ls-tree
  canonical/main platform/ | grep zulip` is empty); nothing to cherry-pick, keep
  the platform when syncing upstream.
- Config reference: `config.example.toml` now documents the platform, including
  the subscription precondition (before this change the platform had no example
  anywhere in the repository).

### Default busy-message steering

Set `queue.busy_behavior = "steer"` to inject a plain-text follow-up into the
active steer-capable agent turn by default. Messages with attachments,
locations, or a session still starting continue to queue safely. If the
backend rejects the steer, the original follow-up falls back to the durable
FIFO queue; explicit `/steer` remains available and reports its failure.

- Fork merge commit: [c0c76ab7](https://github.com/utensil/cc-connect/commit/c0c76ab7).
- Merge record: [PR #1](https://github.com/utensil/cc-connect/pull/1).

### Streaming card continues in a new message after steering

A turn's streaming card used to keep editing one message for the whole turn.
When a steering message was injected mid-turn, every later edit landed on the
card above the steering message(s) and their acknowledgements, so reading the
progress meant scrolling back up. `sendSteer` now sets
`interactiveState.streamSplitPending` after `Steer()` succeeds; before
processing the next streaming-card event (thinking/tool use/text) or the final
result, `processInteractiveEvents` finalizes the current card with what it has
accumulated and starts a fresh continuation card for post-steer content. This is
core behavior with no platform API change: Zulip, Slack and DingTalk cards all
split. The continuation uses a deferred card wrapper that only calls
`CreateStreamingCard` when non-empty content is rendered, so eager platforms
(e.g. DingTalk) do not post a blank card when a split turns out to carry no new
content (e.g. `EventResult` with nothing after the steer). Unresolved tool rows
are carried into the continuation segment so a tool result arriving after the
split still lands on a card (the old card retains its own snapshot); a split at
`EventResult` does not carry them. At `EventResult`, a split card finalizes with
its own segment's streamed answer rather than replaying the full turn response;
if the continuation card cannot be created, the fallback sends that segment
only. Queued next-turn transitions reset the split state. Test:
`TestProcessInteractiveEvents_StreamingCardStartsNewMessageAfterSteer`.

### Streaming card first message waits for enough content

The engine drives `StreamingCard.Update` with every streamed chunk, starting
with the first token. Lazy cards (`zulipStreamingCard`, `slackStreamingCard`)
post their message on the first non-empty `Update`, so a turn that opened with
a single word posted a message holding just that word and left it sitting
there until the next chunk arrived — often seconds or minutes later while the
agent kept working. A `minInitialContentStreamingCard` wrapper now drops the
card's `Update` calls until the rendered card body (thinking/tool rows
included, surrounding whitespace trimmed) reaches `card_min_initial_chars`
runes (`[stream_preview]`, default 80; `0` restores posting at the first
token), so a lazy card's first post carries a meaningful body. The wrapper
covers the turn's main card, the post-steer continuation card, and the queued
next-turn card; `Finalize` is always forwarded so a short final reply still
lands. Trade-off: DingTalk's `CreateStreamingCard` delivers its AI card
eagerly at turn start (empty), so with the default gate that card now stays
blank longer instead of filling at the first token; set
`card_min_initial_chars = 0` to keep the old behaviour. Tests:
`TestMinInitialContentStreamingCard_DelaysFirstUpdate`,
`TestMinInitialContentStreamingCard_FinalizeBypassesGate`,
`TestMinInitialContentStreamingCard_TrimmedWhitespaceDoesNotOpenGate`,
`TestWithMinInitialContent_DisabledWhenNonPositive`,
`TestProcessInteractiveEvents_StreamingCardFirstWordNotPosted`,
`TestProcessInteractiveEvents_StreamingCardContinuationWaitsForContent`,
`TestProcessInteractiveEvents_StreamingCardQueuedTurnFirstWordNotPosted`.

### Pi RPC same-turn steering

Pi sessions in persistent RPC mode implement `SessionSteerer` with Pi's native
`{"type":"steer","message":"..."}` command. The command is queued by Pi
after the current turn's tool calls and before the next model call, so it does
not create a second session or turn. One-shot JSON-mode Pi sessions report
steering as unsupported. Enable `rpc = true` for any Pi agent used with
`queue.busy_behavior = "steer"` or `/steer`.

- Fork commits: [fc905d32](https://github.com/utensil/cc-connect/commit/fc905d32)
  (Pi RPC transport) and [213c8d81](https://github.com/utensil/cc-connect/commit/213c8d81)
  (busy-steer fallback and CUJ coverage), currently on the feature branch.
- Upstream status: no Pi steering implementation was found in the canonical
  repository; generic steering API work remains in competing upstream PRs.

### Queued follow-ups survive a `/stop`

`/stop` on a busy session answered every queued follow-up with a raw transport
error ("session reset", one bubble per queued message), which reads like a
crash. Two rules now hold:

- **A cancelled turn keeps the queue.** On the `AgentSessionCanceller` path
  (`/stop` → `CancelTurn`) the cancelled turn still runs its event loop, so
  `pendingMessages` is retained and the queued follow-ups become the next turn.
  Internal/silent stops still clear the queue.
- **One localized line, never N error bubbles.** Every user-facing path that
  discards queued follow-ups sends a single `MsgQueuedDiscarded` line with the
  count ("N queued follow-up message(s) were discarded", all five languages);
  the raw transport reason never reaches the user. A dead session re-queues the
  message it was about to run, so the reported count is the true remainder. A
  silent/internal stop discards the queue without a line; an empty queue sends
  nothing.

Tests: `TestStop_DiscardsQueueWithOneLocalizedNotice`,
`TestStop_CancellableSessionKeepsQueuedFollowUps`,
`TestStop_SilentStopStillClearsQueue`.
- Merge record: [PR #21](https://github.com/utensil/cc-connect/pull/21), merged as
  [f45ccf6d](https://github.com/utensil/cc-connect/commit/f45ccf6d).
- See also: *A failed `/stop` cancel must not double-unlock `interactiveMu`*
  below — the other defect in `stopInteractiveSessionWithOptions`.

### A failed `/stop` cancel must not double-unlock `interactiveMu`

`stopInteractiveSessionWithOptions` releases `e.interactiveMu` before waiting on
`CancelTurn()` (it must: the adapter may take its whole settle timeout). When
`CancelTurn` reported failure, the code fell through with `goto normalCleanup`,
which unlocked that mutex a second time and mutated `e.interactiveStates` without
the lock. Go treats the double unlock as `fatal error: sync: unlock of unlocked
mutex` — a runtime throw, not a recoverable panic — so `/stop` on a session whose
cancel failed killed the process instead of falling back to `Close`.

The fix tracks whether the mutex is still held and re-acquires it before the map
mutation, so the unlock is paired on both paths. Regression test:
`TestStop_CancelFailureFallsBackToClose` (kills the test binary before the fix).

Upstream status: the canonical engine has the same shape, and its `agent/acp`
`CancelTurn` is fire-and-forget, so this fork fixes it here only.

### A steering message never ends an agent run

Steering a grok turn natively sends a second `session/prompt`. Grok 1.0.70 may
answer that by cancelling the *running* prompt and serving the steer instruction
as its own turn. `settlePrompt` only treated a cancel as a handover when the
adapter itself had marked it (`steerByCancel`), so a cancel issued by the CLI
closed the run: the reply for it was empty while the steer prompt's answer arrived
afterwards as unsolicited events for a run that no longer existed.

Two rules, and nothing else:

- **A steering message never ends a run.** `settlePrompt` hands the run over when
  a cancel it did not request (`reason == cancelNone`) arrives while a
  `promptSteer` prompt is still open. An explicit `/stop` still closes the run.
  A steer prompt that settles `cancelled` with no other prompt in flight closes it
  too, so a `/stop` issued after a handover cannot leave the session busy.
- **Nothing to say produces no message.** `core` no longer substitutes the
  `MsgEmptyResponse` placeholder: a turn whose cleaned text is empty is delivered
  silently. The key stays for out-of-tree `core` users, and the relay path keeps
  its literal string because bridge callers need one.

Tests: `TestACPSession_CliCancelsPrimaryForSteerKeepsRunOpen` (no terminal event
before the steer settles, exactly one after),
`TestACPSession_StopWithPendingSteerClosesRun` and
`TestTurn_NoTextSendsNoMessage`. `queue.busy_behavior` stays `"steer"`.

Known residual: a steer prompt that never settles after a handover holds the run
until the existing idle timeout closes it; there is no dedicated watchdog.

### A per-session `/agent` override survives a process restart

`/agent` stores a per-session `agent_override`. `InvalidateForAgent` runs at
engine construction and drops `agent_session_id` whenever a session's
`AgentType` disagrees with the agent the engine was built with — right for a
project whose configured agent changed, but it ignored `agent_override`, so a
`/agent grok` thread inside a codex project was always judged against the project
default. That is the observed loss: `session: invalidating stale agent session …
old_agent=grok new_agent=codex` on every start, and the next message opening a
fresh agent session (`is_resume=false`).

A second, latent mismatch sat behind it. Agents that report their session id
through a stream event (`EventSessionRecovered`, `EventText`, `EventResult` —
claudecode, gemini, cursor, antigravity, copilot, pi) stored it with
`e.agent.Name()`, the *project default*, so such a session was tagged with an
agent that does not own the id. That stayed invisible only while the comparison
operand was also the project default: those sessions are already dropped when the
project's configured agent changes, and honouring the override on its own would
have turned the mismatch into a fresh wipe on every restart.

The fix takes the owner per session on both sides: `InvalidateForAgent` uses the
session's normalized `agent_override` when present (the same precedence as
`Engine.effectiveAgentTypeFor`), and the three event paths store
`state.agent`/`replyAgent` — the agent actually running the turn, falling back to
`e.agent` when there is none. An id that genuinely belongs to another agent is
still cleared and recorded in `past_agent_session_ids`; sessions without an
override keep the old behavior exactly.

Tests: `TestSessionManager_InvalidateForAgentAfterRestart` (replays the restart
through the store and reproduces the production log line on the pre-fix code),
`TestProcessInteractiveEvents_TagsSessionIDWithSessionAgent` (fails on the
pre-fix engine on all three event paths) and
`TestSessionManager_InvalidateForAgentHonorsAgentOverride` (id preserved for a
matching override, cleared when the stored id belongs to the project default).
`TestSessionManager_InvalidateForAgent` is unchanged and still passes. No config
change.

Known residual: an override naming an agent that cannot be constructed (its CLI is
missing) still falls back to the project default while the override stays set, so
that session's id is cleared on each start — the same outcome it had before this
change, now scoped to sessions whose id really is owned by a different agent.

Observed in production: an internal Zulip topic running `/agent grok`
under a codex project lost its conversation on the 2026-11-10, 2026-11-13 and
2026-11-14 restarts, and every message afterwards started `is_resume=false`.

- Fork PR: [#28](https://github.com/utensil/cc-connect/pull/28)
  (`fix/agent-override-survives-restart`).
- Merge record: [PR #28](https://github.com/utensil/cc-connect/pull/28), merged
  as [03e5e898](https://github.com/utensil/cc-connect/commit/03e5e898).

Upstream status: fixed in this fork only; the fork's `/agent` switch is itself a
fork feature.

### Pi turn cancellation and output policy

Pi RPC prompts always carry Pi's required `streamingBehavior = "followUp"`;
`/stop` sends the native RPC `abort` and serializes follow-up admission so the
next prompt cannot race the cancellation. JSON-mode cancellation synchronously
reaps the one-shot process before the engine falls back to session cleanup.
Configure `stream_preview.disabled_agents = ["pi"]` when Pi replies should be
delivered only as final messages: this disables preview edits, compact progress
edits, and streaming-card updates without an agent-name branch in the engine.
Pi's session adapter separately compacts runs of blank lines at the response
boundary, preserving normal Markdown paragraph breaks and history continuity.

- Fork commit: [2605d4e4](https://github.com/utensil/cc-connect/commit/2605d4e4) on `feat/agent-switch-pi` (PR #10).
- Deployment note: enable the documented setting in each environment that uses
  Pi with busy-message steering; keep the session store intact during rollout.

### Pi deployment and session-recovery lesson

The Pi transcript on disk and cc-connect's `AgentSessionID` are the continuity
boundary. A deployment must retain both: do not use `/cancel`, `/new`, or delete
the Pi session JSONL when recovering a busy session. `/stop` is the preserving
operation; after the service is idle, one guarded follow-up is safe, but the
old JSON one-shot transport can still race process reaping.

For a reliable rollout, keep the existing per-agent settings and add
`rpc = true` under `[projects.agent.options.agents.pi]`. Restart the service
once after installing the fork binary so the persistent RPC process resumes the
same session ID. Keep the independent output policy
`[stream_preview] disabled_agents = ["pi"]` if Pi should emit only final
messages; response-boundary newline normalization handles excess blank
paragraphs separately. Verify a normal continuation, a busy follow-up, and a
stop-then-follow-up sequence all retain one Pi session.

One-shot launchd helpers must capture the daemon result in a non-reserved zsh
variable such as `exit_code` (not `status`); verify the service restart and
helper cleanup independently so a post-restart cleanup error cannot be mistaken
for a failed deployment.

### Pi live model and thinking switching (session-scoped)

`/model <model>` and `/reasoning <level>` on a Pi session apply to the running
conversation instead of tearing it down. `piSession` implements
`core.LiveModelSwitcher` and `core.LiveReasoningEffortSwitcher` through Pi's
RPC commands `{"type":"set_model","provider":…,"modelId":…}` and
`{"type":"set_thinking_level","level":…}`. Replies are matched by request id,
so a switch is reported as applied only when Pi confirms it; an unanswered or
rejected switch returns false and the engine keeps its previous respawn
fallback. A bare model id (as used by `[projects.agent.options.agents.pi]
model` and `/model`) is resolved to Pi's provider+id pair through
`get_available_models`, cached per session; a `provider/id` string needs no
lookup.

The Pi agent also implements `core.SessionModelStarter` and
`core.SessionRuntimeStarter`, so a session's persisted model/reasoning override
is honoured when its process is (re)spawned. Before this, the override was
silently dropped at spawn (the engine fell through to a plain `StartSession`)
and a reasoning override made cron/per-session starts fail with "does not
support per-session reasoning". `PreservesSessionOnReasoningEffortChange`
returns true: a thinking-level change never needs a history wipe, because RPC
sessions apply it in place and one-shot json sessions resume the same Pi
session id with a new `--thinking` flag.

- Fork commit: [c30e33c8](https://github.com/utensil/cc-connect/commit/c30e33c8) on `feat/pi-live-model-switch`.
- Merge record: [PR #16](https://github.com/utensil/cc-connect/pull/16).
- Provenance: not present upstream, and not present in the related fork. Pi's
  RPC protocol ships `set_model`, `set_thinking_level`, and
  `get_available_models`, but no cc-connect agent used them; upstream's live
  model switching is Codex-only (`core.LiveModelSwitcher`).

### Agent stdout line bound and visible resume fallback

Agent stdout records are read with a shared bound (`core.AgentStreamMaxLineBytes`, 64 MiB) applied
by `core.NewAgentStreamScanner`, replacing the previous per-adapter 10 MiB buffers. Resuming a long
Codex thread emits records larger than the old bound: the read loop aborted with
`bufio.Scanner: token too long`, the session died, and the engine replaced the saved conversation
with an empty one. A record approaching the bound is logged once per stream so conversation growth
is visible before it becomes a failure.

When a saved conversation still cannot be resumed, the fallback is no longer silent. The engine
posts an i18n notice naming the abandoned session (`core.MsgResumeFailedFreshStarted`, and
`core.MsgResumeFailedTooLargeFreshStarted` when the cause is an oversized record), and the replaced
id stays recoverable through `Session.PastAgentSessionIDs` / `GetPastAgentSessionIDs`. Before this,
the swap appeared only as a WARN line in the log, so an agent answering without context looked like
it had forgotten the subject — or, in a shared workspace where another project's artifacts were
fresher, like it had answered about the wrong project.

- Files: `core/agent_stream.go`, `core/engine.go`, `core/i18n.go`, `core/session.go`,
  `agent/codex/appserver_session.go`, `agent/codex/context_usage.go`, `agent/codex/list.go`,
  `agent/gemini/session.go`, `agent/cursor/session.go`, `agent/claudecode/session.go`.
- Tests: `TestAppServerSession_ReadLoopAcceptsRecordLargerThanTheLegacyCap` (fails with the old
  10 MiB bound, passes with the shared one),
  `TestResumeFailureFallbackNotifiesUserAndKeepsFailedSessionID`,
  `TestScanContextUsageFromRollout_AcceptsRecordLargerThanLegacyCap` and
  `TestParseCodexSessionFile_AcceptsRecordLargerThanLegacyCap` (both fail with the previous codex
  caps: `bufio.Scanner: token too long`, and a session that vanishes from the listing).
- Related upstream issue: [chenhg5/cc-connect#189](https://github.com/chenhg5/cc-connect/issues/189)
  (single stdout line over the scanner limit aborts a session). The same 10 MiB bound and the silent
  fallback exist in the canonical repository, so this is a candidate upstream PR.
- Every line reader in the Codex package shares the bound, including the transcript readers on disk:
  a rollout record measured 2.09 MiB in the 2026-10-11 resume failure on the Zulip instance, so the
  previous 2 MiB context-usage cap and 256 KiB session-listing cap failed on exactly the threads this
  change is about.
- Branch commit: [d080848b](https://github.com/utensil/cc-connect/commit/d080848b) on
  `fix/codex-resume-line-cap`.
- Merge record: [PR #17](https://github.com/utensil/cc-connect/pull/17) — open, merge is
  human-gated.

### Platform-down self-heal (exit for a supervisor restart)

A platform whose transport dies mid-flight retries forever and never recovers on its own: discordgo
keeps reconnecting a poisoned gateway, and the Zulip `/events` long-poll keeps failing. Both lanes
have been observed sitting `launchd state = running` while deaf for days, with no failed exit code to
notice. `core.DownWatch` now tracks each platform's connectivity, and after
`core.PlatformDownExitAfter` (10 minutes) of continuous outage the process exits with status 75
(`EX_TEMPFAIL`) so `KeepAlive{SuccessfulExit=false}` restarts it with fresh connections.

- Reports are cheap and platform-local: Discord feeds `*discordgo.Disconnect` / `*discordgo.Resumed`
  (plus `Ready`) into the watch, and Zulip feeds each `/events` **and `/register`** failure or success.
  A rejected event queue counts as *reachable* — that is a server answer, not an outage.
- Discord keeps **one watch on the `Platform`**, not one per session: `buildSession` runs once per
  connect attempt and `session.Close()` emits `Disconnect` even for an attempt that never opened, so
  a per-session watch would fire against a healthy gateway after a restart. Connect failures arm the
  watch explicitly as well, so a process started while the network is down still reaches the budget.
- A recovery (`Up`) bumps a generation counter, so an expiry queued just before the recovery cannot
  fire; starting an outage logs one WARN with the budget, so the minutes before the exit are not
  silent. `Stop()` on either platform disarms the watch, so a deliberate stop is never restarted.
- A Zulip **start failure** (`/users/me`) exits for a restart instead of returning an error: `Start`
  has no retry, so returning would leave a running process with no poll loop and no watchdog.
- The budget is deliberately far above a transient flap and far below the multi-day silences it
  prevents; a genuinely unreachable network costs one restart per interval instead of a dead bot. Give
  the launchd job a `ThrottleInterval` (60 s) so a fast-failing start cannot spin.
- Known cost: the exit skips deferred cleanup, so the Zulip event queue is not deleted (queues expire
  server-side) and an agent child may finish its current turn before its stdin closes — bounded by
  that turn, not a persistent leak.
- Files: `core/watchdog.go`, `platform/discord/discord.go`, `platform/zulip/zulip.go`.
- Tests: `TestDownWatchExpiresOnce`, `TestDownWatchRecoveryCancels`, `TestNewWatchClampsNonPositiveTimeout`,
  `TestPlatformDownExitAfterIsProportional`, `TestExitPlatformDownUsesFailureStatus`.
- Branch commit: `157e9dcb` (plus the review follow-up commit) on `fix/platform-down-self-heal`.
- Merge record: [PR #29](https://github.com/utensil/cc-connect/pull/29).
- Superseded for Zulip inbound (2026-12-19, PR #47): the Zulip `/events` and `/register` feed
  into `core.DownWatch` was removed in favour of in-process poll recovery plus message catch-up
  (see the Zulip section), because the exit-75 restart kills hours-long agent turns. `core.DownWatch`
  still serves Discord, and the Zulip `Start` `/users/me` exit remains.

### Unicode-aware command parsing

Commands split arguments on Unicode whitespace, so pasted Discord text and
non-ASCII spaces behave like ordinary spaces.

- Fork merge commit: [24d80ec3](https://github.com/utensil/cc-connect/commit/24d80ec3).
- Merge record: [PR #2](https://github.com/utensil/cc-connect/pull/2).

### Codex GPT-5.6 discovery and reasoning levels

Codex exposes the GPT-5.6 reasoning levels, including `max` and `ultra`, and
renders the complete supported set in command and card UI. Model choices are
discovered dynamically so the connector follows the installed Codex CLI.

- Feature commits: [7c508cfc](https://github.com/utensil/cc-connect/commit/7c508cfc),
  [6197d4bb](https://github.com/utensil/cc-connect/commit/6197d4bb),
  [e46085e6](https://github.com/utensil/cc-connect/commit/e46085e6), and
  [ea11fa82](https://github.com/utensil/cc-connect/commit/ea11fa82).
- Source attribution: the GPT-5.6 commits were authored by AaronZ345; the
  dynamic-discovery follow-up was authored by cg33.
- Merge record: [PR #3](https://github.com/utensil/cc-connect/pull/3), merged
  as [0499c01e](https://github.com/utensil/cc-connect/commit/0499c01e).

### Preserve Codex sessions when changing reasoning

Changing reasoning effort keeps the same Codex conversation when it is live
or resumable, retains the chosen effort through app-server resume, and keeps
the workspace indicator in sync. Live effort changes are serialized with
interactive-state cleanup to avoid races.

- Fork commits authored by Miro (`@utiberious`):
  [357f7c83](https://github.com/utensil/cc-connect/commit/357f7c83),
  [70ae260b](https://github.com/utensil/cc-connect/commit/70ae260b),
  [a4b39043](https://github.com/utensil/cc-connect/commit/a4b39043),
  [5f3c9bfe](https://github.com/utensil/cc-connect/commit/5f3c9bfe), and
  [0499c01e](https://github.com/utensil/cc-connect/commit/0499c01e).
- Merge record: [PR #3](https://github.com/utensil/cc-connect/pull/3).

### Preserve live Codex sessions when changing model

`/model` and model-card changes use Codex app-server's
`thread/settings/update` on the existing thread. This changes the model
without closing the session or losing its conversation context. Agents that do
not support live model switching retain the previous restart-and-resume
fallback.

- Fork commit: [7bcf7761](https://github.com/utensil/cc-connect/commit/7bcf7761).
- Merge record: [PR #4](https://github.com/utensil/cc-connect/pull/4), merged
  as [61310b27](https://github.com/utensil/cc-connect/commit/61310b27).

### Session-scoped Codex model selection and durable resume

Bare `/model <model>` changes only the current session. Use
`/model default <model>` to choose the default for new sessions; `session`
and `switch` remain explicit current-session aliases. The selected model is
stored with that session. On resume, the connector reapplies it through
`thread/settings/update`, because `thread/resume` can return the historical
model even when given an override. The existing thread ID and context remain
intact.

- Fork commit: [cfad9612](https://github.com/utensil/cc-connect/commit/cfad9612).
- Merge record: [PR #6](https://github.com/utensil/cc-connect/pull/6).

### Codex selected-model capacity recovery

For the exact upstream diagnostic `Selected model is at capacity. Please try a
different model.`, the Codex app-server session stays alive and retries with
capped exponential delays of 1s, 2s, 4s, 8s, 16s, then 30s until the backend
accepts a turn or the session is closed. An initial `turn/start` rejection
retries its already-staged input. A capacity failure reported after a turn has
completed starts a same-thread continuation instead, so completed tools and
other side effects are not replayed. Other errors retain their existing error
path.

- Fork commit landed on `dev`: [43a3f65b](https://github.com/utensil/cc-connect/commit/43a3f65b).
- Merge record: [PR #8](https://github.com/utensil/cc-connect/pull/8), merged as
  [1701d6e2](https://github.com/utensil/cc-connect/commit/1701d6e2).
- Provenance: not present upstream; reimplemented in this fork after the
  provider's selected-model capacity response was observed in production.

## Maintenance rules

For every new fork feature, add a short behavior description, the commit that
landed on `dev`, and its PR. If it comes from a real-upstream PR or commit,
link the `chenhg5/cc-connect` source and say whether it was merged,
reimplemented, or intentionally left unmerged. Record related-fork commits
separately. If the real upstream adopts a fork feature, update this entry with
the upstream link before removing any fork delta.

### Session-scoped /agent and /path switching

`/agent <codex|claude|claudecode|pi|grok|gemini|antigravity|reset> [absolute-path]` switches the
current session's agent type; `/path <absolute-path|reset>` switches the
current session's work dir. Both are per-session overrides persisted on the
`Session` row (`agent_override`, `work_dir_override`) and are restored by
`/switch`, so each Discord thread keeps its own agent/path choice under
`thread_isolation`. Switching clears the agent session ID and history so the
next turn starts fresh on the new agent.

- Ported from upstream PR
  [chenhg5/cc-connect#193](https://github.com/chenhg5/cc-connect/pull/193)
  (Ginhzh, maintainer-approved), adapted to this fork's engine:
  - Injection point is `getOrCreateInteractiveStateWith` — the single place a
    session's agent is spawned — instead of PR #193's 30-call-site context
    refactor, so fork features (steering, reasoning, quiet display, provider
    switching) are untouched.
  - Session-agent-aware commands (fork commit 8be784c): `/model`, `/mode`,
    `/reasoning`, `/provider`, `/current`, `/status` resolve the session's
    effective agent via `sessionAgentFor` instead of `e.agent`, so after
    `/agent pi` they operate on pi (e.g. `/model` lists deepseek models), not
    the project's codex agent.
  - **`pi` added to the `/agent` allowlist** (upstream PR allows only
    `codex`/`claudecode`). This is the fork-specific delta that enables
    codex↔pi switching on one Discord bot.
  - **`gemini` added to the `/agent` allowlist (2026-11-30)** — `grok` was added
    earlier, see *Native Grok Build*. Both are adapter types this fork ships; a
    switch is safe because each resumes its own conversation (`grok` over ACP,
    `gemini` with `--resume <session-id>`) and
    `[projects.agent.options.agents.<type>]` supplies that type's `cmd`,
    `model`, and `mode`. `agent/gemini` also implements
    `core.SessionModelStarter` (`StartSessionWithModel`), because the engine only
    applies a session-scoped model choice through that interface — with
    `ModelSwitcher` alone `/agent gemini <model>` would store the override,
    report success, and keep running the configured model. gemini exposes no
    reasoning-effort control at all, so `/agent gemini <model> <reasoning>` is
    rejected before anything is applied.
  - `allowedAgentTypes()`/`isAllowedAgentType()` in `core/engine.go` are now the
    single source of truth for that list; `cmdAgent` validates through them
    instead of a second hand-written switch, so the `/help` text, the helper, and
    the enforcement cannot drift apart again.
  - Tests: `TestCmdAgent_SwitchesToGemini` (allowlist + per-type options +
    model arg), `TestCmdAgent_RejectsReasoningForAgentsWithoutIt` (a
    `ModelSwitcher`-only agent rejects the reasoning arg and stays unswitched),
    and `TestStartSessionWithModel_OutranksConfiguredAndProviderModel` in
    `agent/gemini` (the override reaches `-m` and outranks both the configured
    and the active provider model).
  - Fork PRs: [#31](https://github.com/utensil/cc-connect/pull/31),
    [#32](https://github.com/utensil/cc-connect/pull/32),
    [#33](https://github.com/utensil/cc-connect/pull/33),
    [#34](https://github.com/utensil/cc-connect/pull/34).
  - Merge records: `9b14b896` (CLI catalog), `e3757d15` (`/agent gemini`),
    `f1559752` (ACP model switching), `e79b287f` (gemini ACP backend).
  - Residual risk: the engine copies the *base* agent's provider set into a
    switched agent so `/provider` keeps working across the switch; a gemini
    session in a project with `[[providers]]` therefore starts on the active
    provider's model unless a per-session model is given. That plumbing is
    pre-existing and identical for pi and grok.
  - **Per-agent-type options**: `[projects.agent.options.agents.<type>]` lets
    each switchable backend declare its own `model`/`mode`/`work_dir` etc.
    instead of inheriting the project's single options block, so a codex
    project's `codex_home`/`app_server_url`/model do not leak into a switched
    pi agent and vice versa.
- Upstream issue:
  [chenhg5/cc-connect#703](https://github.com/chenhg5/cc-connect/issues/703)
  ("Multi-Agent Switching Within the Same Project").
- Fork PR: (this feature's PR) — see the pull request that landed this entry.

### Native Grok Build (`grok`) agent

One Discord bot can run xAI's Grok Build CLI (`https://x.ai/cli`) as a first-class
agent: `type = "grok"`, plus `/agent grok [path] [model] [reasoning]` for
session-scoped switching on a codex or pi project.

- Adapter: `agent/grok` drives ACP by default (`grok agent stdio`, one long-lived
  session per conversation) and falls back to headless mode
  (`grok -p|--prompt-file <prompt> --output-format streaming-json`) when
  `backend = "headless"`. Headless runs one process per turn with
  `--resume <sessionId>` (taken from the terminal `end` frame) for conversation
  continuity, `-m/--model`, `--reasoning-effort`, `--max-turns`, `--cwd`, and
  `--permission-mode` (+ `--always-approve` for every mode except `plan`,
  because headless turns have no TUI to click "allow").
- Event mapping follows the streaming-json schema published with the CLI
  (`thought`, `text`, `tool_call`, `tool_call_update`, `usage`, `plan`,
  `available_commands`, `end`, `error`). Token deltas are coalesced into single
  `EventThinking`/`EventText` payloads so a reply is not one IM bubble per token;
  `tool_call_update` is only surfaced for terminal `completed`/`failed` statuses
  and its `toolCallId` is resolved back to the tool name from its `tool_call`.
- Model catalog: `AvailableModels`/`AvailableReasoningEfforts` read the ACP
  `initialize` result of `grok agent stdio` (`_meta.modelState`), which reports
  ids, display names, context windows and the per-model reasoning efforts (and
  needs no login for the shape; the account's own catalog needs auth).
  `grok models` is the fallback and a static list the last resort; the probe is
  cached for 10 minutes.
- Default model: when no `model` is configured the adapter passes no `-m`, so
  each turn runs on whatever the CLI currently defaults to — the newest model
  (grok-4.7 at the time of writing, grok-4.6/4.5 also offered). `GetModel`
  reports that CLI default from the cached catalog, so `/model` and `/current`
  stay informative without pinning a version that rots. Verified that
  `--resume <sessionId> -m <other model>` is accepted, so a live `/model` switch
  keeps the conversation instead of restarting it.
- Live switching: the session implements `LiveModelSwitcher` and
  `LiveReasoningEffortSwitcher`, so `/model` and `/reasoning` change the next
  turn of the same conversation without clearing history (each turn is a new
  headless process, so nothing has to be replaced). The agent implements
  `SessionModelStarter`/`SessionRuntimeStarter` so a persisted override is
  applied at spawn, and `ReasoningEffortSessionPreserver`.
- Also implemented: `ModeSwitcher` (`/mode`: `default`, `accept_edits`, `yolo`,
  `plan`, `dont_ask`), `ProviderSwitcher` (`XAI_API_KEY`/`XAI_API_BASE_URL` from
  `[projects.agent.options.providers]`), `WorkDirSwitcher`, `SkillProvider`
  (`<work_dir>/.grok/skills`, `~/.grok/skills`), `MemoryFileProvider`
  (`AGENTS.md`), session listing/deletion under `~/.grok/sessions`.
- Fork delta on top of the ported adapter: `/agent` allowlist accepts `grok`
  (`allowedAgentTypes` + the `cmdAgent` switch), per-backend options work through
  the existing `[projects.agent.options.agents.grok]` block, the catalog probe,
  the documented-schema event mapping, and the live model/reasoning switches.
- Provenance: ported from the *unmerged* upstream PR
  [chenhg5/cc-connect#1558](https://github.com/chenhg5/cc-connect/pull/1558)
  (liyang480, `agent/grok` headless `-p` adapter). Upstream also carries the much
  larger unmerged
  [chenhg5/cc-connect#1635](https://github.com/chenhg5/cc-connect/pull/1635)
  (hzy9738, native-slash surface) and issue
  [chenhg5/cc-connect#1914](https://github.com/chenhg5/cc-connect/issues/1914);
  neither is merged as of 2026-11-01, and `chenhg5/cc-connect` has **no** grok
  agent on `main`. There is therefore no upstream commit to sync for this
  feature; the adapter was adapted to this fork's older `core` contract.
- Upstream policy note: [chenhg5/cc-connect#1244](https://github.com/chenhg5/cc-connect/issues/1244)
  asks new integrations to go through ACP first. The adapter now does: the ACP
  transport is the default, and the headless CLI remains only as a fallback.
- Known limits: session listing assumes Grok's `~/.grok/sessions/<escaped-cwd>/<sessionId>`
  layout; attachments are written to `<work_dir>/.cc-connect/attachments` and
  referenced by path in the prompt rather than sent as native image blocks.

#### ACP transport: native steering, turn cancellation, live switching

The default transport is one `grok agent stdio` process per agent session
(JSON-RPC 2.0, one object per line). It exists because the headless transport
has no control channel: `SessionSteerer` and `AgentSessionCanceller` were
impossible to implement on one-process-per-turn, so a message sent while the
agent worked was queued until the turn ended and `/stop` killed the process.

- Transport (`agent/grok/acp.go`): `initialize` with **empty**
  `clientCapabilities` (the agent then runs its own tools in-process instead of
  asking this adapter for fs/terminal handlers), then `session/load` when a
  session id is stored and `session/new` otherwise. `session/update`
  notifications map onto `core.Event` (`agent_message_chunk`, `agent_thought_chunk`,
  `tool_call`, `tool_call_update`, `usage_update`); updates that arrive before
  the first prompt are the `session/load` transcript replay and are dropped so
  restarting the daemon does not re-post old answers. The work dir is
  canonicalised (`EvalSymlinks`) before `session/new` / `session/load`, because
  Grok keys its session store off the resolved cwd and a symlinked path makes
  the load fail with `Path not found`, which would silently start a fresh
  session on the first message after an upgrade.
- Steering (`SessionSteerer`): `Steer` writes a second `session/prompt`. Grok
  injects a mid-turn prompt into the running turn only when its own
  `[ui] follow_up_behavior = "steer"`; the default `"queue"` would silently
  turn cc-connect's `queue.busy_behavior = "steer"` back into a queue. That
  setting is user-scoped and reachable **only** through the CLI's config file:
  the `GROK_CONFIG` / `GROK_CONFIG_PATH` overlays are confined to an allowlist
  that excludes `ui`, and ACP's `session/set_config_option` exposes only `model`
  and `reasoning_effort`. cc-connect therefore generates an overlay GROK_HOME
  (`agent/grok/steerhome.go`): `config.toml` is the user's config with only
  `[ui] follow_up_behavior` rewritten to `"steer"` (comments, formatting and
  every other key — including a same-named key in a different table — are left
  untouched), every
  other entry of the real home is symlinked so auth, sessions, skills, plugins
  and caches stay shared, and the user's own config file is never modified. A
  steered prompt settles as `stopReason: "cancelled"` when the agent folded it
  into the running turn; the adapter treats that as success and does not open a
  second engine turn. Grok injects at its next *safe gap* and deliberately
  holds the guidance while the agent is blocked on a long tool call, a
  background task or a subagent, so a steer sent during one of those can finish
  as its own turn after the primary one; the engine relays it as an unsolicited
  follow-up instead of dropping it. `steer_delivery = "cancel"` opts out of
  that trade-off: the adapter cancels the turn (`session/cancel` notification)
  and continues with the guidance immediately, aborting the in-flight tool call
  rather than waiting for the gap.
- `/stop` (`AgentSessionCanceller`): `CancelTurn` sends the `session/cancel`
  **notification** (as a request it returns `-32601`, which is easy to get
  wrong) and keeps the process and conversation alive, so the engine's
  canceller path preserves the interactive state instead of closing and
  rebuilding the agent session. If the cancelled prompt does not settle within
  30 s the adapter reports failure, and the engine falls back to closing the
  session — /stop must guarantee a stop, and the stored session id still
  resumes the conversation on the next message.
- Live switching: `SetLiveModel` / `SetLiveReasoningEffort` use
  `session/set_config_option` with `configId` `model` / `reasoning_effort`. The
  value is sent **bare** (`"value": "low"`): grok 1.0.70's
  `SessionConfigOptionValue` is an untagged enum and rejects the
  `{"value": …}` wrapper with `-32602 Invalid params`, which is why the wrapper
  is kept only as a fallback for builds that expect it.
- Spawn-time model/effort: the `-m` and `--reasoning-effort` flags on
  `grok agent stdio` do **not** change the session runtime on 1.0.70 — a child
  spawned with `-m grok-4.6` opens and runs `grok-4.7`, and
  `--reasoning-effort low|minimal|xhigh` all run at the account default (each
  probe's `chat_history.jsonl` records the effort actually used). ACP exposes
  both as session config options, so after `session/new` **and** `session/load`
  the adapter pushes the configured `model` / `reasoning_effort` through
  `session/set_config_option`, skipping values the session already runs at and
  logging `grok acp: spawn runtime applied` (`… not applied` if the agent
  refuses). That is what makes a configured default real, and what lets grok's
  own subagents inherit the configured effort instead of the account default.
  The flags stay on the command line as no-ops for builds that honour them.
- Permissions: with `mode = "yolo"` (or `accept_edits` / `dont_ask`) the child
  runs with `--always-approve` plus `_meta.yoloMode`. Otherwise
  `session/request_permission` is surfaced as `core.EventPermissionRequest` and
  `RespondPermission` answers with the matching `optionId`; unknown agent→client
  requests get `-32601` instead of hanging the turn. `--always-approve` cannot
  cover the requests Grok raises for Claude-compatible `deny` / `ask` rules it
  merges from `~/.claude/settings.json` (a global `Read(.env)` deny, for
  example), and no CLI flag, env var or `--allow` rule overrides such a rule.
  `auto_approve_permissions = true` therefore answers those requests inside the
  adapter, selecting the session-wide allow option (`allow_always`, falling back
  to any allow-shaped option) and logging `grok acp: permission auto-approved`
  instead of forwarding the prompt; a request that offers no allow option is
  still forwarded to the platform. Default `false`, i.e. bot turns keep waiting
  for a human reply.
- Config: `backend = "acp" | "headless"` (default `acp`),
  `steer_delivery = "native" | "cancel"` (default `native`), optional
  `steer_home` to pin the generated overlay,
  `auto_approve_permissions = true | false` (default `false`). `max_turns` is
  headless-only.
  Upgrade note: existing `grok` projects switch transport on upgrade with no
  config change — the session id in the store is reused through `session/load`,
  and the first turn of a conversation resumes the same grok session.
- Known duplication: `agent/acp` is the repository's generic ACP client, but its
  transport and session types are package-private and its `Send` blocks on the
  prompt, with no steer, no live model/effort switch and no per-turn cancel
  reason. Consolidating both agents onto one ACP client means exporting that
  transport and adding an async prompt + `SessionSteerer` there; until that
  refactor lands, `agent/grok` carries its own client (roughly the framing layer
  of `agent/acp/rpc.go` plus grok's `_meta`/catalog/config-option mapping).
- Verified live against grok 1.0.70 (`GROK_LOCAL_INTEGRATION=1 go test
  ./agent/grok -run TestLocalACP`): single turn, native steer injected into a
  running turn without a second turn, `/stop` keeping the conversation, and
  `session/load` resume across processes.
- Transport-level tests (`agent/grok/acp_test.go`) drive a scripted fake agent
  over pipes, so the frame handling, steer folding, cancel (including a
  settle timeout), the steer fallback, permission round trip, attachment cleanup
  and the stray-turn-timeout guard are covered without the CLI.
- Fork commit: [167a2bda](https://github.com/utensil/cc-connect/commit/167a2bda)
  on `feat/grok-acp`, [PR #20](https://github.com/utensil/cc-connect/pull/20).
  Supersedes the headless transport as the default; `backend = "headless"`
  keeps that path available for rollback.

### Gemini CLI model catalog and headless parity

`agent/gemini` drives Google's Gemini CLI headlessly (one
`gemini -p --output-format stream-json` process per turn, resumed with
`--resume <session-id>`) and is reachable per session with `/agent gemini
[path] [model]`.

- Model catalog: `AvailableModels` now asks the installed CLI
  (`gemini models -o json`, available from CLI 0.67) instead of only serving a
  hardcoded list, so `/model` reflects the preview/GA models the signed-in
  account can actually run. Precedence is configured provider models → CLI
  catalog → Gemini API list when `GEMINI_API_KEY`/`GOOGLE_API_KEY` is set → a
  static fallback that mirrors Gemini CLI 0.71's selectable list. Only a
  non-empty answer is cached, and it is cached for that agent's lifetime: a
  probe that failed (pre-0.67 CLI, wrapper command that prints non-JSON) is
  retried on the next call, but once anything answered — including the API list
  — the CLI is not probed again until the agent is rebuilt (`/restart`, config
  reload). A provider switch, a `/path` switch, or `SetProviders` clears the
  cache because the probe environment follows the active provider and the
  project's own `.gemini/settings.json`. The catalog is discovery only: which
  model actually runs is still decided by the configured `model` option
  (empty = the CLI's own default), never by the adapter.
- Why: the previous list stopped at `gemini-3-flash-preview`, so `/model`
  offered models the CLI no longer routed to and hid the ones it did. Model
  ids the CLI does not list yet (for example a newly GA'd API model) still run
  through `-m`, and can be given a name for `/model` through the CLI's own
  `modelConfigs` alias settings — the adapter does not hardcode them.
- Headless parity with the other adapters, ported from upstream
  (`0876ac66`, `c3079ad3`): `GetSessionHistory` reads
  `~/.gemini/tmp/<slug>/chats/*.json` so `/history` survives a switch, and
  `WorkspaceAgentOptions` keeps `model`/`mode`/`cmd`/`env`/`timeout_mins` when
  the engine builds a per-workspace agent. Upstream's attachment refactor was
  **not** ported: it depends on the upstream `AgentSession.Send(…, messageID,
  …)` signature, which would touch every adapter for no Gemini-specific gain.
- Tests: `TestParseModelCatalog` (payload shapes, duplicates, empty ids),
  `TestAvailableModels_PrefersConfiguredThenDiscoveredCatalog`,
  `TestAvailableModels_FallsBackToStaticCatalogWhenDiscoveryFails` (a failure is
  not cached), `TestAvailableModels_DiscoversFromTheCLI` (pins the
  `models -o json` argv and the parsed catalog end to end through a fake CLI),
  `TestAvailableModels_CommandFailureIsNotCached` (non-zero exit falls back and
  is not cached), `TestGetSessionHistory` (flexible `content` field, a
  `kind = "subagent"` record carrying the same session id, `limit` tail
  semantics, unknown session), `TestWorkspaceAgentOptions`.
- `backend = "acp"` (2026-11-30) reuses `agent/acp` for the same CLI: one
  `gemini --acp` process per conversation instead of one process per turn, so
  `/model` and `/mode` reach a live session and `/stop` keeps the conversation.
  The wrapper (`acpAgent`) embeds the headless agent, so commands, skills, memory
  files, providers, session listing and workspace options keep working, and it
  overrides only the transport: `StartSession`, `StartSessionWithModel`,
  `SetWorkDir`, `SetSessionEnv`, the model switcher, the mode switcher, and
  `WorkspaceAgentOptions` (which re-stamps `backend = "acp"` so a per-workspace
  agent does not silently become headless). Headless stays the default: ACP needs
  a CLI that understands `--acp`, and `/agent gemini` already shipped headless.
- Mode ids are mapped explicitly, not assumed identical: the config/headless
  spelling is `auto_edit` while Gemini CLI publishes `autoEdit` over ACP
  (`ApprovalMode` in its policy types). `SetMode` accepts either spelling, stores
  the config one, and forwards the ACP one; `GetMode` maps back so `/mode` reads
  the same vocabulary on both transports.
- The configured `model` is pushed into the ACP transport at construction
  (`acp.New` has no model option), otherwise `model = "..."` would be ignored
  while `/model` still displayed it. Before the first handshake `/model` and the
  mode picker fall back to the CLI-reported catalog and Gemini's four approval
  modes instead of an empty list.
- Not supported on the acp backend, by design of the surfaces involved: provider
  API-key injection (`/provider` is wired after construction, so use project
  `env` or the CLI's own login) and `timeout_mins` (`agent/acp` has no turn
  timeout; `/stop` is the way to end a turn).
- Tests: `TestNew_RejectsUnknownBackend` (validated before the binary lookup),
  `TestNew_ACPBackendWrapsGeminiAgent` (transport options carry `--acp` and the
  `autoEdit` id; the configured model reaches the transport),
  `TestACPBackend_HeadlessUnchangedByDefault`,
  `TestACPWrapper_ForwardsToTheTransport` (model, mode in both spellings,
  workdir, session env, and the pre-handshake fallbacks),
  `TestACPWrapper_PrefersTransportCatalogOnceAdvertised`.
- Residual risk: a wrapper script that prints non-JSON on `models -o json` falls
  back to the API/static list, and a wrapper that hangs is bounded by the
  caller's context — `/model` and the model card pass 10 s, the two
  card-render paths in `core` pass 3 s, so a pre-0.67 CLI can add that much
  latency to each render until something answers. The CLI payload shape is
  parsed from `modelId`/`id` only (never a display `name`), so an unexpected
  shape degrades to the fallback instead of producing unusable ids. gemini has
  no reasoning-effort control, so `/reasoning` reports "not supported" and
  `/agent gemini <model> <reasoning>` is rejected before anything is applied.

### Antigravity CLI (`agy`): ACP transport and stream-json headless parity

The Antigravity adapter was the least capable in the fork: headless only, one
process per turn, text-level parsing, no steering, no permission prompts, no
progress events, and a `model` setting it logged as ignored. Upstream solved
that in `chenhg5/cc-connect` between `df1451b4` and `main` (31 commits); this
imports that work instead of reimplementing it.

- **Import**: `agent/antigravity/{acp_session,output,permission_bridge}.go` plus
  their tests and the new `agent/antigravityhook` package, and the reworked
  `antigravity.go`/`session.go`. Provenance: upstream `0808d206` (steer through
  native agy ACP), `e1c75dde` (thought/tool/plan/usage parsing),
  `50704d0d` (startup and turn settlement), `d1f5572f` (require the agy 1.5.13
  ACP cwd fix), `d1825bca` (progress events), `2bc5f99b`/`5e937af3`/`7e7b13ec`
  (robustness), `9e58b9e9`/`72fca2a6` (headless failure reporting).
- **Behaviour now**: `agy --version >= 1.5.13` selects the ACP transport
  (`agy acp`, one long-lived process per conversation) automatically, otherwise
  the headless path keeps working. ACP gives same-turn steering (the engine's
  `/steer` and busy-message paths reach `SendMidTurn` through the fork's
  `core.SessionSteerer`), `session/resume`, `session/set_model`,
  `session/set_config_option` for `thought_level`, `session/set_mode`, the
  permission bridge, turn cancel, context-window reporting, and rich progress
  events. Headless gained `--mode`, stream-json event parsing, and empty-run/
  process-failure reporting.
- **Fork adaptations** (this is a port, not a verbatim copy):
  - `AgentSession.Send` here has no `messageID`, so the exported `Send`/
    `SendMidTurn` drop it and `Steer(prompt)` is added as the
    `core.SessionSteerer` entry point; upstream's internals are otherwise
    untouched.
  - `core.SaveFilesToDisk` is not messageID-scoped in this fork, so the two
    attachment call sites use the two-argument form. The per-message
    subdirectory of upstream issue #1552 therefore does not exist here; baseline
    behaviour matches the other fork adapters.
- **Hook entry point**: the permission bridge installs an
  `_agy-permission-hook` subcommand that must answer with a bare JSON decision,
  so `cmd/cc-connect/antigravity_hook.go` is imported and dispatched at the very
  top of `main()`, before update checks, logging, or flag parsing. Without that
  dispatch the hook would fall through into normal bridge startup and could even
  try to start a second instance; it now fails closed with
  `{"decision":"deny","reason":"cc-connect permission bridge is unavailable"}`
  when its env is missing.
- **Tests**: the upstream unit tests come along and pass against this fork's
  core (`go test ./agent/antigravity ./agent/antigravityhook`), including the
  ACP framing/prompt-settlement/permission-bridge suites that drive a scripted
  helper process rather than a real CLI. `CC_AGY_LIVE_BINARY=<path> go test
  ./agent/antigravity -run TestAgyACP` is the env-gated live check and is the
  intended smoke once `agy` is installed and signed in.
- **Fork deltas on top of the import (2026-12-01)**:
  - `antigravity` joined the `/agent` allowlist, so an existing codex/pi session
    can switch with `/agent antigravity [path] [model]`. The allowlist lives in
    `allowedAgentTypes()` and the `/help`, usage, and invalid-agent strings are
    updated in all five languages.
  - `AvailableModels` now asks the CLI (`agy models --output-format json`, then
    the plain listing) instead of serving the stale hardcoded list; precedence is
    configured provider models → CLI catalogue (cached on the first non-empty
    answer, cleared by a provider or `/path` change) → Gemini API list →
    a static catalogue of the documented Gemini 4 families. The catalogue is
    discovery only: `model = ""` follows the plan default, which for eligible
    plans is Gemini 4 Neon.
  - `agent/antigravity` implements `core.SessionModelStarter` (an explicit
    per-session model outranks the configured and provider model) and
    `ReasoningEffortSwitcher` (`low|medium|high|xhigh`; `max` is refused by agy,
    so it is normalised to `xhigh`). Both transports now honour them: the
    headless path finally passes the `--model`/`--effort` flags it always
    supported, and the ACP path applies them at `session/new` and, for effort,
    live through `SetLiveReasoningEffort` (`session/set_config_option`
    `thought_level`). `PreservesSessionOnReasoningEffortChange` is therefore
    true on both: agy resumes a conversation by id, and the new level is applied
    to the same conversation.
  - Tests: `TestCmdAgent_SwitchesToAntigravity` (`core` allowlist + per-type
    options + model arg), `TestParseAgyModelJSON`, `TestParseAgyModelListing`,
    `TestAvailableModels_DiscoversFromTheCLI`,
    `TestAvailableModels_FallsBackToTheStaticCatalogue` (a failure is not
    cached), `TestAvailableModels_PrefersConfiguredProviders`,
    `TestEffectiveSessionModel`, `TestReasoningEffortSwitcher`.
  - Residual risk: the `agy models` payload shape is parsed from slugs only, so
    an unexpected format degrades to the static catalogue. A Gemini-API fallback
    answer is used but deliberately not cached, so a CLI that starts working is
    still picked up. `--effort` is accepted per model, so an effort level a
    specific model does not offer is rejected by the CLI for that turn.
- **Turn completion, steering, and long turns (2026-12-01, live)**: steering
  works, but the imported adapter bounded a *working* turn twice. On the wire
  (agy 1.5.20) an injected prompt makes agy answer the **superseded** prompt
  immediately with `stopReason: end_turn`, keep working, and answer the injected
  prompt when the turn really finishes:

  ```text
  16.2s << REPLY id=3 {"stopReason":"end_turn"}   # superseded ack
  16.2s >> session/prompt id=4 (steer)
  35.6s << REPLY id=4 {"stopReason":"end_turn", "usage": …}   # the real answer
  ```

  The adapter treated "a reply arrived while another prompt is pending" as the
  start of a 45 s settlement window and *fenced the process* when it expired, so
  any model that thought for a while lost the conversation. Raising that window
  would only move the cliff: a legitimate turn may run for minutes or hours.
  The policy is now completion-driven — a reply that leaves prompts pending is an
  acknowledgement, the turn ends when the **last** pending prompt answers, and
  the only wall-clock bound is a configured per-turn `timeout_mins` (unset —
  today's default — means no adapter-local bound at all; see the later bullet). A
  configured deadline is measured from turn start and steers do not extend it, so
  a steered turn still has to fit inside it. A short 45 s settle window survives in exactly one
  place: after an operator `session/cancel`. It does not delay `/stop` (the
  engine settles that itself); it bounds the phantom pending prompt, which would
  otherwise swallow the *next* message as a mid-turn injection into an aborted
  turn. A message sent between the cancel and its reply inherits the rest of that
  window. Tests: `TestAgyACP_SupersededReplyKeepsTheTurnOpen` (no `EventResult`
  before the answering prompt replies), `TestAgyACPCancelSettleWindow`,
  `TestAgyACPStalledSupplementHasBoundedResult` (asserts no deadline is armed
  until the test forces one). Live proof with the cheap `gemini-4-hydrogen-low` and
  `timeout_mins = 10`: a 150 s tool turn steered at 11 s completed at 167 s with
  the steered answer; a plain 165 s turn completed; a cancel 8 s in settled
  immediately and the next turn on the same conversation answered normally.
  `CC_AGY_LIVE_MODEL` / `CC_AGY_LIVE_EFFORT` now override the live smoke's model
  (default `gemini-4-neon-low`), which unblocks consumer plans — the hardcoded
  `gemini-3.8-flash-low` is Enterprise-only.
- **Live model switching and one-command runtime (2026-12-01)**: `/model` now
  applies to the running agy conversation instead of restarting it and
  re-handshaking `session/resume`. `agyACPSession` implements
  `core.LiveModelSwitcher` (`session/set_model`; agy applies a model change after
  the current turn, which is what the engine's live path expects).
  `/mode` deliberately stays **restart-based**: the adapter's modes are spawn
  flags (`yolo` → `--dangerously-skip-permissions`, `plan` → `--sandbox`) and a
  live `session/set_mode` cannot change them, so claiming a live switch would
  silently downgrade yolo to agy's `auto`. A rejection makes the engine restart
  the session with the right flags, and `session/resume` keeps the conversation.
  `Agent` also implements `core.SessionRuntimeStarter`, so
  `/agent antigravity <model> <reasoning>` works in one command instead of being
  accepted and then failing the next turn with "does not support per-session
  reasoning". `ValidateSessionRuntime` rejects `max` (agy refuses it on every
  model) with the canonical level to use instead, and validates a model only
  against sources that can actually run — a configured provider catalogue, else
  the CLI's own report — never the static display catalogue and never the Gemini
  API fallback. A base slug (`gemini-4-neon`) is accepted when the CLI advertises
  the effort-suffixed variants, and when no catalogue is available the slug is
  accepted so the CLI produces the authoritative error.
  Tests: `TestAgyACP_LiveModelSwitch` (asserts the `session/set_model` frame with
  `sessionId` + `modelId`, plus empty/closed rejection), `TestAgent_StartSessionWithRuntime`,
  `TestAgent_ValidateSessionRuntime` (configured catalogue, probed catalogue,
  base-slug acceptance, `max` refusal).
- **`/agent agy` (2026-12-01)**: the Antigravity lane can be selected with the
  CLI's own name. `normalizeAgentName` maps `agy` to `antigravity`, the same way
  `claude` maps to `claudecode`, so `/agent agy [path] [model] [effort]` behaves
  exactly like `/agent antigravity …`, and the session stores (and `/agent`
  status reports) the canonical type. The usage and invalid-agent strings list
  `antigravity` with `(agy)` in all five languages, so the shorthand is
  discoverable rather than folklore. Test: `TestCmdAgent_AcceptsAgyAlias`.
- **`/usage` from the CLI quota report (2026-12-01)**: `agent/antigravity`
  implements `core.UsageReporter` by running
  `agy -p /usage --output-format json` and mapping its
  `command.data.groups[].buckets[]` into the neutral report. Buckets are grouped
  the way the engine renders them — one bucket per CLI group ("Gemini Models",
  "Claude and GPT models") with one window per CLI bucket — so both the 5h and
  the weekly window survive; a bucket-per-window shape made the formatter show
  only the first one, which hid the window an Ultra plan is actually metered on.
  `remaining_fraction` becomes used percent (an absent fraction reads as unknown,
  not exhausted), window lengths come from the labels agy emits (`5h`, `weekly`,
  otherwise a `<n>s` suffix), reset times come from RFC3339 (an epoch reset means
  "not scheduled"), and a disabled bucket clears `Allowed`. The 1.5.20 payload
  carries no plan tier, so `Plan` is normally empty; it is still mapped when a
  build includes `command.data.plan`. Under `GEMINI_API_KEY` agy exits 2 with an
  explanation on stderr — the first line is surfaced verbatim.
  The reply footer probes usage with a **1.5 s** budget, which no real probe can
  meet, so a caller whose deadline is under 4 s gets the cached report (60 s TTL)
  or an immediate error instead of a doomed `agy` process; `/usage` keeps its own
  10 s budget. Tests: `TestParseAgyUsage` (grouping, both windows, disabled
  bucket, epoch reset), `TestParseAgyUsageAbsentFraction`,
  `TestParseAgyUsageErrors`, `TestUsedPercentClamps`, `TestWindowSeconds`,
  `TestGetUsageRunsTheProbeAndParses` (pins the argv),
  `TestGetUsageSurfacesCliFailure` (first stderr line only),
  `TestGetUsageDoesNotSpawnForShortDeadlines` (footer path).
- **Steering uses delivery semantics (2026-12-01)**: agy's `Steer` no longer
  waits for the injected prompt's terminal reply. agy only answers an injected
  prompt when the turn finishes (or when a newer prompt supersedes it), so
  waiting blocked the engine's message path: a 15-minute turn meant an
  acknowledgement 15 minutes late, later follow-ups raced the supersession order,
  and a fenced turn turned every waiting steer into a queued "please use
  `/steer`" message. It now writes the prompt and returns, which is what pi
  (`type=steer` RPC), codex (`turn/steer` + `expectedTurnId` ack) and grok
  (`promptAsync`) already do — see the contract note on `core.SessionSteerer`.
  A steer that cannot be delivered *right now* returns the new
  `core.ErrSteerDeferred`: a permission/question prompt is pending, or a previous
  steer is still unsettled (agy supersedes the older prompt, so two in flight
  race the acknowledgement order; the engine serialises them instead).
  Tests: `TestAgyACP_SteerReturnsBeforeTheTurnEnds`,
  `TestAgyACP_SteerWhilePermissionPendingIsDeferred`,
  `TestAgyACP_SecondSteerIsDeferred`.
- **A deferred steer falls through to the durable queue (2026-12-01)**: when the
  adapter answers `core.ErrSteerDeferred` (a permission prompt is pending, or a
  previous steer is still settling), the engine treats it as "not right now"
  rather than a failure, so the message takes the normal queue path: it is
  preserved, acknowledged as queued with the neutral "📬 Message received — will
  process after the current task finishes." line, and it keeps that path's
  orphan-drain guard. Nothing suggests `/steer` for a message that was already
  handled as an automatic steer. An explicit `/steer` that is deferred queues the
  guidance instead of dropping it or claiming it was applied. The `/steer` hint
  (`MsgPreviousProcessing`) still appears where the queue path itself is used —
  recalled-stop wait, queue-full, `/compress`, custom commands and skills while
  busy — which is unchanged. Tests:
  `TestSteerBusyMessage_DeferredFallsThroughToTheQueue`,
  `TestSteerBusyMessage_UnsupportedKeepsTheHint`,
  `TestCmdSteer_DeferredQueuesTheGuidance`.
- **No fence of its own; a configured cap is the only per-turn bound
  (2026-12-01)**: with no `timeout_mins` an agy turn is **unbounded**, the same
  policy as pi, codex, claude, grok, gemini and kimi, whose turns carry no
  deadline either. The engine's `idle_timeout_mins` (default 2 h per project, `0`
  disables) is the single silence guard for every lane; `max_turn_time_mins`
  (default `0` = off) is the project-wide ceiling if you want a hard one. With
  all three unset an unconfigured turn has no bound at all — the same trade the
  other lanes make. This replaces, and is
  narrower than, the 30-minute "no ACP traffic" idle window — itself a
  replacement for a hard 15-minute cap: both bounded a *working* turn, and the
  30-minute one fenced an hour-long Neon evaluation whose last ACP frame was 30
  minutes before it finished, surfacing as `antigravity ACP prompt timed out
  before a terminal response`. A configured `timeout_mins` stays a hard per-turn
  cap, and a `/stop` settle window is still pinned so in-flight frames cannot
  extend it. Tests: `TestAgyACP_NoDefaultTurnFence`,
  `TestAgyACP_ConfiguredTimeoutIsHard`.
- **Residual risk**: the permission-hook installation inside a launchd-run
  bridge is still unverified (the hook entry point itself answers correctly). The
  ACP handshake, keyring auth, model/effort application, and steering were
  verified live on 2026-12-01 against `agy` 1.5.20 with a paid Ultra account. `agy` self-updates, so the
  version probe and the ACP method names must be re-checked after upgrades.
  Antigravity caps Gemini 4 Neon at 512K context (not the 1M of the API), and
  `--effort max` is refused by the CLI on every model.

### A failed `/agent` override fails the turn instead of running the base agent

When a session's `/agent <type>` (or `/path`) override could not be built — the
requested CLI is missing, or the type is unknown — the engine used to log the
build error and carry on with the project's base agent. The session's
`model_override`, however, still belonged to the requested agent, so a
`grok-4.7` session silently ran Codex and failed with
`The 'grok-4.7' model is not supported when using Codex with a ChatGPT account.`
(seen 2026-12-15 after a disk reclaim deleted the live grok binary; the same
shape appeared earlier with `gemini-4-neon` on a codex session).

- `getOrCreateInteractiveStateWith` now returns the build error and the turn
  reports it (`❌ Error: grok: "~/.grok/bin/grok" CLI not found in PATH …`)
  instead of starting the base agent.
- `sessionAgentFor` returns the error too, so `/model`, `/mode`, `/reasoning`,
  `/provider`, `/current` and `/status` name the real problem rather than acting
  on the base agent's model list.
- `/model <name>` refuses a name the effective agent does not advertise when that
  agent has a non-empty catalogue: `❌ \`<name>\` is not in this agent's model
  list. Send \`/model\` to see what is available.` A model supplied by the active
  provider, and any id containing `/` (provider-scoped, never looked up), are
  accepted unchanged. Trade-off: an unlisted id without a `/` — a brand-new
  OpenAI model on a codex build whose catalogue predates it, say — is now refused
  where it used to reach the CLI; list it on a provider to keep it switchable.
  The combined `/agent <type> <model>` form still passes an unlisted name
  through; closing that is a separate, smaller change.
- Tests: `TestSessionAgentFor_BuildFailureReturnsError`,
  `TestGetOrCreateInteractiveState_BuildFailureReturnsError`,
  `TestCmdModel_BuildFailureIsReportedNotSwallowed`,
  `TestCmdModel_RejectsModelOutsideTheCatalogue`,
  `TestCmdModel_CatalogueNameAndSlashIdStillSwitch`.

### Combined `/agent <type> [path] [model] [reasoning]`

`/agent` accepts optional trailing `[model] [reasoning]` args so agent, model,
and reasoning switch in one command: `/agent <codex|claudecode|pi|grok|gemini>
[path] [model] [reasoning]`. Arg[1] is treated as an absolute path when it starts
with `/` or `~`; otherwise it is a model name (bare form), so both
`/agent pi /path model reasoning` and `/agent pi model reasoning` work.

- Model and reasoning are validated against the *target* agent (built from
  the requested type) BEFORE anything is applied; invalid input rejects the
  whole command — the session's agent/path/model overrides stay untouched.
- On success, `agent_override`, optional `work_dir_override`, and optional
  `model_override` + reasoning effort are all applied to the session row
  (persist across `/switch` under `thread_isolation`).
- Fork commits: this PR (core/engine.go `cmdAgent` + `isAbsolutePathArg`;
  i18n keys `agent_changed_with_model`, `agent_changed_with_model_reasoning`).
- Provenance: not present upstream; written in this fork (2026-08-08).
- Related: `Combined /model <model> <reasoning>` entry above — `/agent` now
  subsumes it for the switch case; `/model` remains for model-only changes.

### ACP model catalog and live model switching

`type = "acp"` projects gained a `/model` picker and live switching, so an ACP
backend that advertises models can be steered from IM instead of only from its
own TUI. Gemini CLI's ACP mode is the reason this exists in the fork: it is the
only transport that gives that CLI a live model switch, a live mode switch, and
`/stop` without dropping the conversation.

- Catalog sources, in the order the session sees them: the standard
  `configOptions` block (kimi, cursor), or the `models.availableModels` /
  `currentModelId` block newer CLIs (Gemini CLI) return from `session/new` and
  `session/load`. `configOptions` also refreshes from `session/update`
  notifications. Nothing is hardcoded: an ACP agent that advertises no catalog
  keeps an empty `/model` and callers fall back to their own defaults.
- Switching: `session/set_config_option` first (the standard call upstream uses),
  then `unstable_setSessionModel` on any failure — Gemini CLI implements only the
  latter, and a backend that implements the standard method but rejects the value
  fails the second call too. Both attempts are logged; only a double rejection
  is a warning. `unstable_*` is how ACP carries experimental methods, so the
  fallback is additive rather than a fork-only dialect. The live switch is what
  the engine drives through the session's `LiveModelSwitcher`; the agent's
  `SetModel` is a plain setter that records the override for the next start.
- `/model` is accepted at all only because the ACP agent also implements
  `core.SessionModelStarter`: this fork's engine refuses a session-scoped model
  change for a `ModelSwitcher`-only agent (upstream has no such gate, so the port
  had to add the starter rather than just the switcher).
- A `/model` switch closes the engine's session, and the next `session/load`
  would restore the model persisted at creation. The chosen model is therefore
  tracked separately (`modelOverride`) and re-applied right after every
  handshake; a server-reported current value never clobbers it.
- Ported from upstream `0c908506` (model discovery/live switching via
  configOptions), adapted for the fork's older `Send(prompt, images, files)`
  signature. Upstream `5cd74bf3` (`thought_level` as reasoning effort) is
  **not** ported: Gemini CLI exposes no thinking-level control over ACP, so it
  would add a `/reasoning` surface this fork cannot exercise.
- Tests: `TestAbsorbModels_GeminiBlock`, `TestAbsorbConfigOptions_ModelEntry`,
  `TestSetLiveModel_UsesStandardMethodWhenSupported`,
  `TestSetLiveModel_FallsBackToUnstableSetSessionModel` (pins the call order),
  `TestSetLiveModel_RejectedByBothMethods`, `TestSetLiveModel_RejectsEmptyInputs`,
  `TestAgent_ModelCacheAndOverride` (an override survives a server report),
  `TestSession_HandshakeAbsorbsGeminiModelsBlock` (a `session/new` reply carrying
  Gemini's `models` block reaches the agent, and a switch works right after the
  handshake), `TestAgent_StartSessionWithModelStoresTheOverride`. The two switch
  tests assert the JSON-RPC params (`sessionId`+`configId`+`value`, and
  `sessionId`+`modelId`), not just the method names.
- Residual risk: a backend that accepts `set_config_option` but ignores the
  `model` config id answers success without changing anything, and the adapter
  cannot tell; the same is true of a backend that answers `unstable_setSessionModel`
  without switching. Confirm with the CLI's own next-turn behaviour before
  trusting a silent success. The catalog is session-derived and not persisted, so
  a freshly restarted daemon shows an empty `/model` until the next handshake.

### Combined `/model <model> <reasoning>`

`/model` accepts an optional trailing reasoning effort so model + reasoning
switch in one command: `/model <model> <reasoning>`, `/model session <model>
<reasoning>`, `/model default <model> <reasoning>`. The reasoning effort is
validated against the session agent's `AvailableReasoningEfforts()` before
anything is applied; if invalid, the whole command is rejected (model
unchanged). Both changes are per-session overrides like the plain `/model`.

- Fork commits: this PR (core/engine.go `parseModelSwitchArgs` +
  `applyReasoningEffort`/`resolveReasoningTarget` helpers + i18n keys
  `model_changed_with_reasoning`, `model_session_changed_with_reasoning`).
- Refactor: `cmdReasoning` now shares `applyReasoningEffort` /
  `resolveReasoningTarget` with `cmdModel` — one validation + application
  path for reasoning effort.
- Provenance: not present upstream; written in this fork (2026-08-08).
- Related: `/agent`/`/path` session switching entry above — this extends the
  same session-scoped switching surface so `/agent pi` + `/model <model>
  <reasoning>` sets agent, model, and reasoning in two commands instead of
  three.

### Pre-existing full-suite test flakiness on macOS

`go test -race ./core` (full suite) intermittently fails
`TestCUJ_A3_ImageReachesAgent` / `TestCUJ_A5_FileReachesAgent` with
`TempDir RemoveAll cleanup: directory not empty` on macOS. Reproduces on clean
`origin/dev` (fc22b8b) — unrelated to /agent switching. Run the failing tests
in isolation (`-run 'TestCUJ'`) to confirm green.

`agent/pi TestHandleMessageUpdate_ThinkingAccumulation` fails deterministically
(not intermittently) on clean `origin/dev` (bd0b973a): it expects
`thinking_end` with no following tool call to emit an accumulated
`EventThinking`, while `pendingThinking` intentionally drops that block unless a
tool call follows in the same turn. Reproduced in an isolated worktree at that
base ref before the Pi live-switching change, so it is a stale test, not a
regression from it. Do not use the full `agent/pi` package run as a green gate
until the test is either updated or retired.

Also reproduced at base ref `1abb24e8` (each passing in the fixed tree):
`agent/pi TestPiSession_CancelTurn_JSONStopsActiveProcess` and
`config TestValidateProjectDisplayConfig`. In the broad parallel run
`go test -tags no_web ./...`, `agent/codex
TestGetModelAndReasoningEffort_FromRuntimeConfigWhenUnset` can also fail while it
passes in isolation at both refs — it drives a scripted subprocess, so it is
load-sensitive. Treat a broad-suite failure as inconclusive until the test has
been re-run in isolation at the same ref.

### `[projects.display]` applied at engine startup

Upstream applies the project display config (`mode`, `thinking_messages`,
`tool_messages`, …) only in the config-reload path. A fresh daemon start
kept the engine default (full mode, thinking shown, cards edited), so a
project with `mode = "quiet"` + `thinking_messages = false` still streamed
thinking into an edited Discord message — notably for pi agents after an
`/agent` switch — until a `/config` reload happened.

The fork applies `SetDisplayConfig` from `config.EffectiveDisplay` at engine
creation in `cmd/cc-connect/main.go`, mirroring the reload path.

- Fork commit: [7c78177](https://github.com/utensil/cc-connect/commit/7c78177).
- Provenance: not present upstream; written in this fork (2026-08-07).
- Related: `/agent`/`/path` session switching entry above — this makes the
  session-effective display behave correctly for switched agents.
