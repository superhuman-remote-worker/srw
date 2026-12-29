package main

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// acceptance is what the engine accepts a call with, beside the model.
type acceptance struct {
	Instructions string `json:"instructions"`
	// A name, or {"id": …} for a voice of one's own.
	Voice any `json:"voice"`
	// How soon GPT-Live answers in a pause (empty: the engine's default).
	SpeechEagerness string `json:"speech_eagerness"`
}

// normalize gives an empty voice its default and drops what a voice of one's
// own does not need; false when the voice names nothing.
func (a *acceptance) normalize() bool {
	switch v := a.Voice.(type) {
	case nil:
		a.Voice = "marin"
	case string:
		if v == "" {
			a.Voice = "marin"
		}
	default:
		id := str(object(v)["id"])
		if strings.TrimSpace(id) == "" {
			return false
		}
		a.Voice = map[string]any{"id": id}
	}
	return true
}

// session is the accept's body.
func (a *acceptance) session(model string) map[string]any {
	body := map[string]any{"type": "live", "model": model, "instructions": a.Instructions, "audio": map[string]any{"output": map[string]any{"voice": a.Voice}}, "delegation": map[string]any{"type": "client"}}
	if a.SpeechEagerness != "" {
		body["speech_eagerness"] = a.SpeechEagerness
	}
	return map[string]any{"session": body}
}

// backupVoice is another voice for the same call.
type backupVoice struct {
	Model  string     `json:"model"`
	Accept acceptance `json:"accept"`
}

type handoff struct {
	SessionID  string `json:"session_id"`
	ProviderID string `json:"provider_session_id"`
	JobID      string `json:"job_id"`
	Model      string `json:"model"`
	// What carries the sound: "sip" (also when empty) and "websocket" ring and
	// are accepted here. "webrtc" is a talk a page has with the engine directly;
	// it was running when the handoff was made, since AcceptedAt. Its
	// instructions and greeting went to the engine with its create.
	Transport  string     `json:"transport,omitempty"`
	AcceptedAt *time.Time `json:"accepted_at,omitempty"`
	Accept     acceptance `json:"accept"`
	// What the call is accepted with when the engine refuses Accept.
	Backup *backupVoice `json:"backup,omitempty"`
	// A page's voice got it with the create; here it is for greetingAgainDue.
	Greeting string `json:"greeting_instruction"`
	// What the quiet-line watch sends (empty: no nudge).
	Idle string `json:"idle_instruction"`
	// What is said about a question while the job is still on its way (empty,
	// from an older orchestrator: the fallback, as for a job that never comes).
	Waiting string `json:"waiting_instruction"`
	Texts   struct {
		Fallback string `json:"fallback"`
	} `json:"texts"`
	Limits struct {
		MaxDuration *int `json:"max_duration_s"`
		Fallback    *int `json:"no_job_fallback_s"`
	} `json:"limits"`
	TransferTarget string `json:"transfer_target"`
}

// transports are the ways of carrying sound a handoff may name; /readyz lists
// them, so that a talk is not made for a driver that cannot take it.
var transports = []string{"sip", "websocket", webrtc}

const webrtc = "webrtc"

// page: a talk without a telephone and without an accept.
func (h *handoff) page() bool { return h.Transport == webrtc }

func (h *handoff) normalize(cfg *config) bool {
	if strings.TrimSpace(h.SessionID) == "" || strings.TrimSpace(h.ProviderID) == "" || strings.TrimSpace(h.JobID) == "" || strings.TrimSpace(h.Model) == "" {
		return false
	}
	if h.Transport != "" && !slices.Contains(transports, h.Transport) || h.page() != (h.AcceptedAt != nil && !h.AcceptedAt.IsZero()) {
		return false
	}
	// A page talk comes without instructions: the engine has them, and a
	// driver that does not know such talks refuses it here instead of
	// accepting it as a phone call.
	if !h.page() && strings.TrimSpace(h.Accept.Instructions) == "" {
		return false
	}
	if h.Limits.MaxDuration == nil {
		n := cfg.limits.MaxDuration
		h.Limits.MaxDuration = &n
	}
	if h.Limits.Fallback == nil {
		n := cfg.limits.Fallback
		h.Limits.Fallback = &n
	}
	if !(limits{*h.Limits.MaxDuration, *h.Limits.Fallback}).valid() {
		return false
	}
	if h.page() {
		h.TransferTarget, h.Backup = "", nil
		return true
	}
	if h.TransferTarget == "" {
		h.TransferTarget = cfg.transferTarget
	}
	// A call without a backup is better than none.
	if b := h.Backup; b != nil && (strings.TrimSpace(b.Model) == "" || strings.TrimSpace(b.Accept.Instructions) == "" || !b.Accept.normalize()) {
		h.Backup = nil
	}
	return h.Accept.normalize()
}

type statusView struct {
	SessionID    string     `json:"session_id"`
	ProviderID   string     `json:"provider_session_id"`
	JobID        string     `json:"job_id"`
	Status       string     `json:"status"`
	AcceptedAt   *time.Time `json:"accepted_at"`
	AttachedAt   *time.Time `json:"attached_at"`
	EndedAt      *time.Time `json:"ended_at"`
	CloseReason  *string    `json:"close_reason"`
	UsageSeconds *float64   `json:"usage_seconds"`
}
type bufferedEvent struct {
	at    time.Time
	event event
}
type pendingAppend struct {
	result chan event
	ws     *websocket
}
type session struct {
	d        *driver
	h        handoff
	mu       sync.Mutex
	actionMu sync.Mutex
	view     statusView
	failure  *engineError
	// The refusal of the call's own voice, when the backup was accepted.
	switched        *engineError
	initHTTP        int
	initCode        string
	initialized     chan struct{}
	done            chan struct{}
	ctx             context.Context
	leaseCtx        context.Context
	leaseCancel     context.CancelFunc
	cancel          context.CancelFunc
	owned           bool
	leaseUntil      time.Time
	ws              *websocket
	journal         *journal
	seen            dedupe
	sent            map[string]bool
	delegations     map[string]time.Time
	delegationOrder []string
	retiredAt       *time.Time
	pending         map[string]pendingAppend
	replay          []bufferedEvent
	closed          event
	subscribers     map[chan event]bool
	// The greeter's inputs: whether the engine's timeline runs (session.started
	// or any transcript seen), how many assistant transcript deltas arrived,
	// and a wake-up for a new sideband or the start.
	started         bool
	assistantSpeech int
	// Whether anybody has spoken, and when and on which sideband the engine
	// said that it has started (greetingAgainDue).
	spoken    bool
	startedAt time.Time
	startedOn *websocket
	greetWake chan struct{}
	// The quiet-line watch's inputs: when the line last had speech, a
	// delegation or an append (at first the accept); when the sideband that
	// reports them was attached; the delegations the back office has answered;
	// nudges since the caller last spoke, and nudges in the call (their ids).
	lastActivity time.Time
	wsSince      time.Time
	answered     map[string]bool
	// What the monitor knows about a job that has not joined yet: whether it is
	// over (the lease's answer), and when the voice said about which question
	// that it takes longer.
	jobOver  bool
	told     map[string]time.Time
	nudges   int
	nudgeSeq int
	// A page talk's session.close: its event id, and the sideband and the time
	// it was last sent (closeTalk).
	closeID string
	closeOn *websocket
	closeAt time.Time
}

func newSession(d *driver, h handoff) *session {
	ctx, cancel := context.WithCancel(d.ctx)
	leaseCtx, leaseCancel := context.WithCancel(d.ctx)
	return &session{d: d, h: h, ctx: ctx, cancel: cancel, leaseCtx: leaseCtx, leaseCancel: leaseCancel, initialized: make(chan struct{}), done: make(chan struct{}), view: statusView{SessionID: h.SessionID, ProviderID: h.ProviderID, JobID: h.JobID, Status: "initializing"}, sent: map[string]bool{}, delegations: map[string]time.Time{}, pending: map[string]pendingAppend{}, subscribers: map[chan event]bool{}, greetWake: make(chan struct{}, 1), answered: map[string]bool{}, told: map[string]time.Time{}}
}
func (s *session) wakeGreeter() {
	select {
	case s.greetWake <- struct{}{}:
	default:
	}
}
func (s *session) snapshot() statusView { s.mu.Lock(); defer s.mu.Unlock(); return s.view }
func (s *session) active() bool {
	return s.owned && s.view.Status == "active" && s.ctx.Err() == nil && s.d.clock.Now().Before(s.leaseUntil)
}
func (s *session) setWS(w *websocket) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active() {
		return false
	}
	s.ws = w
	s.wsSince = s.d.clock.Now()
	s.wakeGreeter()
	return true
}
func (s *session) clearWS(w *websocket) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ws == w {
		s.ws = nil
	}
	for id, p := range s.pending {
		if p.ws == w {
			p.result <- event{"type": "error", "code": "not_active", "message": "sideband disconnected"}
			delete(s.pending, id)
		}
	}
}
func (s *session) stopStreams() {
	for ch := range s.subscribers {
		close(ch)
		delete(s.subscribers, ch)
	}
}
func (s *session) loseOwnership() {
	s.mu.Lock()
	s.owned = false
	if s.retiredAt == nil {
		now := s.d.clock.Now()
		s.retiredAt = &now
	}
	w := s.ws
	s.stopStreams()
	s.mu.Unlock()
	s.journal.cancel()
	s.cancel()
	if w != nil {
		w.close()
	}
}
func (s *session) run() {
	defer func() {
		if s.initHTTP != 0 {
			s.d.remove(s)
		}
		close(s.done)
	}()
	s.journal.guard = func() bool {
		s.mu.Lock()
		valid := s.owned && s.d.clock.Now().Before(s.leaseUntil)
		s.mu.Unlock()
		if !valid {
			s.loseOwnership()
		}
		return valid
	}
	go s.journal.run()
	renewDone := make(chan struct{})
	go func() { defer close(renewDone); s.renew() }()
	var wg sync.WaitGroup
	for _, fn := range []func(){s.readLoop, s.monitor, s.greet} {
		wg.Add(1)
		go func(fn func()) { defer wg.Done(); fn() }(fn)
	}
	<-s.ctx.Done()
	s.mu.Lock()
	w := s.ws
	s.mu.Unlock()
	if w != nil {
		w.close()
	}
	wg.Wait()
	s.mu.Lock()
	s.stopStreams()
	owned := s.owned
	v := s.view
	s.mu.Unlock()
	if owned {
		if v.Status == "ended" {
			s.journal.state(map[string]any{"status": "ended", "ended_at": v.EndedAt, "close_reason": v.CloseReason, "usage_seconds": v.UsageSeconds})
		}
		// A normal close retries indefinitely under its renewed lease. Shutdown
		// supplies a bounded drain interval, leaving the call available for adoption.
		flushed := s.journal.flush(s.d.ctx)
		if !flushed && s.d.ctx.Err() != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			flushed = s.journal.flush(ctx)
			cancel()
		}
		s.leaseCancel()
		<-renewDone
		s.mu.Lock()
		owned = s.owned
		s.mu.Unlock()
		if owned {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if flushed {
				s.d.x.retry(ctx, sessionPath(s.h.SessionID)+"/lease", map[string]any{"release": true})
			} else {
				s.d.log("journal_drain_incomplete", map[string]any{"session_id": s.h.SessionID})
			}
			cancel()
		}
	} else {
		s.leaseCancel()
		<-renewDone
	}
	s.journal.cancel()
	<-s.journal.done
}
func (s *session) readLoop() {
	delay := 250 * time.Millisecond
	var outage *time.Time
	for s.ctx.Err() == nil {
		c, err := s.d.x.getCredential(s.ctx)
		var w *websocket
		if err == nil {
			w, err = s.d.dialWS(s.ctx, strings.TrimRight(c.WSBase, "/")+"/live/sessions/"+url.PathEscape(s.h.ProviderID)+"/attach", c.headers())
		}
		if err == nil {
			if !s.setWS(w) {
				w.close()
				return
			}
			outage = nil
			delay = 250 * time.Millisecond
			stop := context.AfterFunc(s.ctx, w.close)
			hbCtx, hbCancel := context.WithCancel(s.ctx)
			hbDone := make(chan struct{})
			go func() {
				defer close(hbDone)
				for pause(hbCtx, s.d.clock, 20*time.Second) {
					if w.write(9, nil) != nil {
						w.close()
						return
					}
				}
			}()
			// The greeting is the greeter's: it waits for the engine's start.
			for s.ctx.Err() == nil {
				b, readErr := w.readText()
				if readErr != nil {
					err = readErr
					break
				}
				var raw map[string]any
				if json.Unmarshal(b, &raw) != nil || raw == nil {
					continue
				}
				s.handleEvent(raw)
			}
			stop()
			hbCancel()
			w.close()
			<-hbDone
			s.clearWS(w)
		}
		if s.ctx.Err() != nil {
			return
		}
		if e, ok := err.(*wsHTTPError); ok && (e.status == 404 || e.status == 409) {
			now := s.d.clock.Now()
			if outage == nil {
				outage = &now
			}
			if now.Sub(*outage) >= 30*time.Second {
				s.recorderLost()
				return
			}
		} else {
			outage = nil
		}
		if !pause(s.ctx, s.d.clock, delay) {
			return
		}
		delay = nextBackoff(delay)
	}
}
func (s *session) markStarted() {
	if !s.started {
		s.started = true
		s.wakeGreeter()
	}
}

// speaker reports, under s.mu, the model of the voice that took the call.
func (s *session) speaker() string {
	if s.switched != nil && s.h.Backup != nil {
		return s.h.Backup.Model
	}
	return s.h.Model
}

// greet sends the greeting append once the engine's audio timeline runs:
// after session.started (live or replayed; a transcript also counts) and the
// settle delay after accept (greetingDelayFor), or after the start wait if
// session.started was missed. GPT-Live takes an append before its start as
// context only and stays silent until the caller speaks. If no assistant speech
// follows within the retry window, one re-prompt goes out on the same sideband.
// A greeting sent before (by this process, or listed in sent_event_ids at
// adoption) is never sent again, and a sideband change during the window cancels
// the re-prompt, because speech in the gap may have gone unseen (duplicate
// greeting, I6).
func (s *session) greet() {
	greetID, retryID := "srw_greeting_"+s.h.SessionID, s.greetingRetryID()
	cfg := s.d.cfg
	var greetedOn, failedOn *websocket
	var greetedAt time.Time
	spoken := 0
	for {
		s.mu.Lock()
		if !s.active() || s.view.AcceptedAt == nil || strings.TrimSpace(s.h.Greeting) == "" || s.h.page() {
			s.mu.Unlock()
			return
		}
		if greetedOn == nil && s.sent[greetID] {
			// Only adoption restores a sent greeting (sent_event_ids).
			s.mu.Unlock()
			s.d.log("greeting_skipped", map[string]any{"session_id": s.h.SessionID, "reason": "already_sent"})
			return
		}
		now, w, started, mark := s.d.clock.Now(), s.ws, s.started, s.assistantSpeech
		accepted := *s.view.AcceptedAt
		delay := cfg.greetingDelay
		if cfg.greetingDelayByModel {
			delay = greetingDelayFor(s.speaker())
		}
		id, due := greetID, accepted.Add(delay)
		if greetedOn == nil && !started {
			if limit := accepted.Add(cfg.greetingStartWait); limit.After(due) {
				due = limit
			}
		}
		if greetedOn != nil {
			id, due = retryID, greetedAt.Add(cfg.greetingRetry)
			skip := ""
			if mark != spoken {
				skip = "assistant_spoke"
			} else if w != greetedOn {
				skip = "sideband_changed"
			}
			if skip != "" {
				s.mu.Unlock()
				s.d.log("greeting_retry_skipped", map[string]any{"session_id": s.h.SessionID, "reason": skip})
				return
			}
		}
		s.mu.Unlock()
		if now.Before(due) || w == nil || w == failedOn {
			var timer <-chan time.Time
			if now.Before(due) {
				timer = s.d.clock.After(due.Sub(now))
			}
			select {
			case <-s.ctx.Done():
				return
			case <-s.greetWake:
			case <-timer:
			}
			continue
		}
		if err := s.sendRecorder(w, "instructions", s.h.Greeting, "", id); err != nil {
			if err != errUnavailable {
				failedOn = w
				w.close()
			}
			continue
		}
		fields := map[string]any{"session_id": s.h.SessionID, "after_accept_ms": now.Sub(accepted).Milliseconds()}
		if id == retryID {
			s.d.log("greeting_retry_sent", fields)
			return
		}
		fields["started"] = started
		s.d.log("greeting_sent", fields)
		if cfg.greetingRetry <= 0 {
			return
		}
		greetedOn, greetedAt, spoken = w, now, mark
	}
}
func (s *session) sendRecorder(w *websocket, kind, content, delegation, id string) error {
	s.actionMu.Lock()
	defer s.actionMu.Unlock()
	s.mu.Lock()
	if !s.active() || s.ws != w {
		s.mu.Unlock()
		return errUnavailable
	}
	if s.sent[id] || strings.TrimSpace(content) == "" || delegation != "" && s.view.AttachedAt != nil {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	var did any
	if delegation != "" {
		did = delegation
	}
	b, _ := json.Marshal(map[string]any{"type": "session." + kind + ".append", "event_id": id, "delegation_id": did, "content": clipAppendContent(content, 1500)})
	if err := w.write(1, b); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active() || s.ws != w {
		return errUnavailable
	}
	s.sent[id] = true
	s.lastActivity = s.d.clock.Now()
	if delegation != "" && kind != "instructions" {
		s.answered[delegation] = true
	}
	rowKind := "instruction"
	if kind == "commentary" {
		rowKind = "fallback"
	}
	s.journal.row(map[string]any{"event_id": id, "kind": rowKind, "speaker": "recorder", "text": content, "delegation_id": did, "payload": map[string]any{}})
	return nil
}
func (s *session) handleEvent(raw map[string]any) {
	if s.h.page() {
		raw = withoutSettings(raw)
	}
	e := parseEvent(raw)
	if e == nil {
		return
	}
	if e["type"] == "closed" {
		s.actionMu.Lock()
		defer s.actionMu.Unlock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active() || !s.seen.first(str(e["event_id"])) {
		return
	}
	switch e["type"] {
	case "append_ack", "error":
		if id := str(e["client_event_id"]); id != "" {
			if p, ok := s.pending[id]; ok {
				p.result <- e
				delete(s.pending, id)
			}
		}
	case "delegation":
		id := str(e["delegation_id"])
		if _, ok := s.delegations[id]; !ok {
			s.delegations[id] = s.d.clock.Now()
			s.delegationOrder = append(s.delegationOrder, id)
		}
		s.lastActivity = s.d.clock.Now()
	case "transcript":
		// Speech of either side means the audio timeline runs. GPT-Live
		// streams both sides' transcripts with the audio, so the last delta
		// is when the line last had speech.
		s.markStarted()
		s.lastActivity = s.d.clock.Now()
		if strings.TrimSpace(str(e["text"])) != "" {
			s.spoken = true
			if e["speaker"] == "assistant" {
				s.assistantSpeech++
			} else {
				s.nudges = 0
			}
		}
	case "other":
		if e["wire_type"] == "session.started" {
			s.startedAt, s.startedOn = s.d.clock.Now(), s.ws
			s.markStarted()
		}
	case "usage":
		n, _ := e["seconds"].(float64)
		s.view.UsageSeconds = &n
	case "closed":
		if n, ok := e["usage_seconds"].(float64); ok {
			s.view.UsageSeconds = &n
		}
		if s.sent[s.idleHangupID()] {
			// The engine calls this driver's hang-up close_requested.
			e["reason"] = "idle"
		}
		reason := str(e["reason"])
		now := s.d.clock.Now()
		s.view.Status = "ended"
		s.view.EndedAt = &now
		s.view.CloseReason = &reason
		s.closed = e
	}
	s.journal.row(journalEvent(e, raw))
	s.broadcastLocked(e)
	if e["type"] == "closed" {
		s.stopStreams()
		s.cancel()
	}
}
func (s *session) broadcastLocked(e event) {
	now := s.d.clock.Now()
	cut := now.Add(-3 * time.Second)
	i := 0
	for i < len(s.replay) && s.replay[i].at.Before(cut) {
		i++
	}
	s.replay = append(s.replay[i:], bufferedEvent{now, e})
	for ch := range s.subscribers {
		select {
		case ch <- e:
		default:
			close(ch)
			delete(s.subscribers, ch)
		}
	}
}
func (s *session) subscribe() ([]event, chan event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cut := s.d.clock.Now().Add(-3 * time.Second)
	replay := []event{}
	hasClosed := false
	for _, b := range s.replay {
		if !b.at.Before(cut) {
			replay = append(replay, b.event)
			if b.event["type"] == "closed" {
				hasClosed = true
			}
		}
	}
	if s.closed != nil && !hasClosed {
		replay = append(replay, s.closed)
	}
	ch := make(chan event, 1024)
	if s.active() {
		s.subscribers[ch] = true
	} else {
		close(ch)
	}
	return replay, ch
}
func (s *session) unsubscribe(ch chan event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subscribers[ch] {
		delete(s.subscribers, ch)
		close(ch)
	}
}
func (s *session) recorderLost() {
	raw := map[string]any{"type": "session.closed", "event_id": "srw_lost_" + s.h.SessionID}
	// recorder_lost is a driver reason, outside the engine's CloseReason enum.
	s.actionMu.Lock()
	s.mu.Lock()
	if !s.active() {
		s.mu.Unlock()
		s.actionMu.Unlock()
		return
	}
	e := event{"type": "closed", "event_id": raw["event_id"], "reason": "recorder_lost", "raw_reason": nil, "usage_seconds": s.view.UsageSeconds}
	now := s.d.clock.Now()
	reason := "recorder_lost"
	s.view.Status = "ended"
	s.view.EndedAt = &now
	s.view.CloseReason = &reason
	s.closed = e
	s.journal.row(map[string]any{"kind": "closed", "event_id": raw["event_id"], "payload": map[string]any{"reason": "recorder_lost"}})
	s.broadcastLocked(e)
	s.stopStreams()
	s.cancel()
	s.mu.Unlock()
	s.actionMu.Unlock()
}
func (s *session) monitor() {
	for pause(s.ctx, s.d.clock, 500*time.Millisecond) {
		s.mu.Lock()
		if !s.active() {
			s.mu.Unlock()
			return
		}
		now := s.d.clock.Now()
		deadline := s.view.AcceptedAt.Add(time.Duration(*s.h.Limits.MaxDuration) * time.Second)
		maxID := "srw_max_duration_" + s.h.SessionID
		hangup := !now.Before(deadline) && !s.sent[maxID]
		w := s.ws
		idle := !hangup && s.idleHangupDue(now)
		again := ""
		if s.closeID != "" && w != nil && (w != s.closeOn || now.Sub(s.closeAt) >= closeRetry) {
			again = s.closeID
		}
		nudgeID := ""
		if w != nil && !idle && s.nudgeDue(now) {
			nudgeID = "srw_idle_" + s.h.SessionID + "_" + strconv.Itoa(s.nudgeSeq+1)
		}
		early, coming := s.earlyQuestions(now)
		silent := s.greetingAgainDue(now)
		s.mu.Unlock()
		if hangup {
			s.hangUp(maxID, "max_duration", nil)
		}
		if idle && s.hangUp(s.idleHangupID(), "idle", s.idleHangupDue) {
			s.d.log("idle_hangup", map[string]any{"session_id": s.h.SessionID})
		}
		if again != "" {
			s.closeTalk(again)
		}
		if silent {
			if err := s.sendRecorder(w, "instructions", s.h.Greeting, "", s.greetingRetryID()); err == nil {
				s.d.log("greeting_retry_sent", map[string]any{"session_id": s.h.SessionID})
			} else if err != errUnavailable {
				w.close()
			}
		}
		if len(early) > 0 && s.speakOfEarlyQuestions(w, early, coming) != nil {
			w.close()
		}
		if nudgeID != "" {
			s.nudge(w, nudgeID)
		}
	}
}

// pageGreetingRetry is how long after the engine's start a page's voice may be
// silent before it is asked to greet once more. The first word came 1.1 to 2.8 s
// after the start in our talks with GPT-Live; a page that connects slowly hears it
// later.
const pageGreetingRetry = 6 * time.Second

func (s *session) greetingRetryID() string { return "srw_greeting_retry_" + s.h.SessionID }

// greetingAgainDue reports, under s.mu, whether the voice of a page's talk has
// left out the greeting it got with the create, which GPT-Live sometimes does. It
// is asked once more, and never when anybody has spoken or words may have been
// missed: a new sideband, or a talk taken over from another driver, whose
// handoff has no greeting.
func (s *session) greetingAgainDue(now time.Time) bool {
	wait := s.d.cfg.greetingRetry
	if !s.h.page() || wait <= 0 || strings.TrimSpace(s.h.Greeting) == "" || s.sent[s.greetingRetryID()] {
		return false
	}
	return !s.spoken && s.startedOn != nil && s.startedOn == s.ws && now.Sub(s.startedAt) >= max(wait, pageGreetingRetry)
}

// jobWait is how long after the talk began the job may take to join before the
// driver stops counting on it. A job that has a workspace to start joined after
// 39 to 60 s in our tests; this is half as long again.
const jobWait = 90 * time.Second

// lineFree is how long nobody must have spoken before the driver says that an
// answer takes longer. GPT-Live follows an instruction at once, also in the
// middle of a sentence, and whoever goes on talking is not waiting in silence.
const lineFree = time.Second

// earlyQuestions returns, under s.mu, the open questions the voice has to say
// something about now, because the job that answers them has not joined, and
// whether the job is still on its way (coming). While it is, the voice says
// once that the answer takes longer and the questions stay open: the job reads
// them in the journal when it joins. After that, for a job that is over or
// takes longer than jobWait, it says the fallback, which settles them.
// Something is due no_job_fallback_s after a question, and as long after the
// last word about it. It then concerns every open question.
func (s *session) earlyQuestions(now time.Time) (open []string, coming bool) {
	if s.ws == nil || s.view.AttachedAt != nil {
		return nil, false
	}
	coming = strings.TrimSpace(s.h.Waiting) != "" && !s.jobOver && now.Sub(*s.view.AcceptedAt) < jobWait
	due := false
	for _, id := range s.delegationOrder {
		if s.answered[id] {
			continue
		}
		open = append(open, id)
		since, told := s.told[id]
		if !told {
			since = s.delegations[id]
		}
		if now.Sub(since) >= time.Duration(*s.h.Limits.Fallback)*time.Second && !(coming && told) {
			due = true
		}
	}
	if !due || coming && now.Sub(s.lastActivity) < lineFree {
		return nil, coming
	}
	return open, coming
}

// speakOfEarlyQuestions says one sentence about all of them, under the id of
// the latest. The journal says of each that it was given up: the job reads
// there which ones the person was told not to wait for.
func (s *session) speakOfEarlyQuestions(w *websocket, open []string, coming bool) error {
	last := open[len(open)-1]
	kind, content, prefix := "commentary", s.h.Texts.Fallback, "srw_fallback_"+s.h.SessionID+"_"
	if coming {
		kind, content, prefix = "instructions", s.h.Waiting, "srw_waiting_"+s.h.SessionID+"_"
	}
	if err := s.sendRecorder(w, kind, content, last, prefix+last); err != nil {
		if err == errUnavailable {
			return nil
		}
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.sent[prefix+last] {
		return nil // the job joined in between, or there is no text
	}
	for _, id := range open {
		if coming {
			s.told[id] = s.d.clock.Now()
			continue
		}
		s.answered[id] = true
		if !s.sent[prefix+id] {
			s.sent[prefix+id] = true
			s.journal.row(map[string]any{"event_id": prefix + id, "kind": "fallback", "speaker": "recorder", "text": content, "delegation_id": id, "payload": map[string]any{"said_with": last}})
		}
	}
	return nil
}

// hangUp ends the call at the engine and journals why. still, when given, is
// asked again under the locks: the line may have come alive since the tick. A
// refused hang-up is tried again at the next tick.
func (s *session) hangUp(id, reason string, still func(time.Time) bool) bool {
	s.actionMu.Lock()
	defer s.actionMu.Unlock()
	s.mu.Lock()
	wanted := s.active() && (still == nil || still(s.d.clock.Now()))
	s.mu.Unlock()
	if !wanted {
		return false
	}
	if s.h.page() {
		if !s.closeTalk(id) {
			return false
		}
	} else {
		c, err := s.d.x.getCredential(s.ctx)
		if err != nil || enginePost(s.ctx, s.d.client, c, s.h.ProviderID, "hangup", nil) != nil {
			return false
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent[id] = true
	s.journal.row(map[string]any{"event_id": id, "kind": "hangup", "speaker": "recorder", "payload": map[string]any{"reason": reason}})
	return true
}
func (s *session) idleHangupID() string { return "srw_idle_hangup_" + s.h.SessionID }

// closeRetry is how long a page talk's session.close may stay without effect
// before it is sent again. Not at every tick: the talk goes on and costs, and
// a refused request does not get better by repeating it twice a second.
const closeRetry = 10 * time.Second

// closeTalk asks the engine over the sideband to end a page's talk; the
// session.closed that answers it ends the session. False: there is no sideband
// now. The monitor sends it again on a new one, and after closeRetry.
func (s *session) closeTalk(id string) bool {
	s.mu.Lock()
	w := s.ws
	active := s.active()
	s.mu.Unlock()
	if !active || w == nil {
		return false
	}
	b, _ := json.Marshal(map[string]any{"type": "session.close", "event_id": id})
	if w.write(1, b) != nil {
		w.close()
		return false
	}
	s.mu.Lock()
	s.closeID, s.closeOn, s.closeAt = id, w, s.d.clock.Now()
	s.mu.Unlock()
	return true
}

// idleHangupDue reports, under s.mu, whether the line has been quiet for
// idle_hangup_s with no question open. Unlike a nudge it needs no speech
// before: a line nobody ever used ends too, counted from its greeting. A nudge
// and the voice's words after it start the silence again, so the nudges come
// first when they are due earlier. Open is the latest delegation without an
// answer: its answer covers the ones before it, as the job reads them. After
// an adoption nothing is due until the line shows a sign of life, because this
// process does not know the questions asked before.
func (s *session) idleHangupDue(now time.Time) bool {
	limit := s.d.cfg.idleHangup
	if s.h.page() && limit <= 0 {
		limit = pageIdleHangup
	}
	if limit <= 0 || s.ws == nil || s.lastActivity.IsZero() || s.sent[s.idleHangupID()] || s.sent["srw_max_duration_"+s.h.SessionID] {
		return false
	}
	if strings.TrimSpace(s.h.Greeting) != "" && !s.h.page() && !s.sent["srw_greeting_"+s.h.SessionID] {
		return false
	}
	if n := len(s.delegationOrder); n > 0 && !s.answered[s.delegationOrder[n-1]] {
		return false
	}
	since := s.lastActivity
	if s.wsSince.After(since) {
		// What was said while the sideband was down is unknown.
		since = s.wsSince
	}
	return now.Sub(since) >= limit
}

// nudgeDue reports, under s.mu, whether the line has been quiet long enough
// for the idle instruction: the voice has spoken (the greeting is out), no
// delegation waits for its answer, nothing happened on the line for
// idle_nudge_ms, and fewer than idle_nudge_max nudges went out since the
// caller last spoke. The voice may have said it is checking without
// delegating, or the caller went quiet (receptionist_expert T9).
func (s *session) nudgeDue(now time.Time) bool {
	cfg := s.d.cfg
	if cfg.idleNudge <= 0 || s.nudges >= cfg.idleNudgeMax || strings.TrimSpace(s.h.Idle) == "" || s.assistantSpeech == 0 || s.lastActivity.IsZero() {
		return false
	}
	for _, id := range s.delegationOrder {
		if !s.answered[id] {
			return false
		}
	}
	return now.Sub(s.lastActivity) >= cfg.idleNudge
}
func (s *session) nudge(w *websocket, id string) {
	if err := s.sendRecorder(w, "instructions", s.h.Idle, "", id); err != nil {
		if err != errUnavailable {
			w.close()
		}
		return
	}
	s.mu.Lock()
	s.nudges++
	s.nudgeSeq++
	n := s.nudges
	s.mu.Unlock()
	s.d.log("idle_nudge_sent", map[string]any{"session_id": s.h.SessionID, "nudge": n})
}
func (s *session) renew() {
	for {
		s.mu.Lock()
		until := s.leaseUntil
		s.mu.Unlock()
		remaining := until.Sub(s.d.clock.Now())
		if remaining <= 0 {
			s.loseOwnership()
			return
		}
		delay := 10 * time.Second
		if remaining < delay {
			delay = remaining
		}
		if !pause(s.leaseCtx, s.d.clock, delay) {
			return
		}
		remaining = until.Sub(s.d.clock.Now())
		if remaining <= 0 {
			s.loseOwnership()
			return
		}
		budget := 5 * time.Second
		if remaining < budget {
			budget = remaining
		}
		ctx, cancel := context.WithTimeout(s.leaseCtx, budget)
		owned, newUntil, over, err := s.d.x.claim(ctx, s.h.SessionID, false)
		cancel()
		if s.leaseCtx.Err() != nil {
			return
		}
		if err == nil && (!owned || !s.d.clock.Now().Before(newUntil)) || err != nil && !s.d.clock.Now().Before(until) {
			s.loseOwnership()
			return
		}
		if err == nil {
			s.mu.Lock()
			s.leaseUntil, s.jobOver = newUntil, over
			s.mu.Unlock()
		}
	}
}
func (s *session) append(ctx context.Context, kind, content string, delegation *string, id string) (int, map[string]any) {
	notActive := func() (int, map[string]any) {
		return 409, map[string]any{"ok": false, "error": map[string]any{"code": "not_active"}}
	}
	s.mu.Lock()
	w := s.ws
	if !s.active() || w == nil {
		s.mu.Unlock()
		return notActive()
	}
	if _, ok := s.pending[id]; ok {
		s.mu.Unlock()
		return 400, map[string]any{"error": map[string]any{"code": "duplicate_event_id"}}
	}
	p := pendingAppend{make(chan event, 1), w}
	s.pending[id] = p
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if current, ok := s.pending[id]; ok && current.result == p.result {
			delete(s.pending, id)
		}
		s.mu.Unlock()
	}()
	b, _ := json.Marshal(map[string]any{"type": "session." + kind + ".append", "event_id": id, "delegation_id": delegation, "content": content})
	if w.write(1, b) != nil {
		w.close()
		return notActive()
	}
	select {
	case e := <-p.result:
		if e["type"] == "append_ack" {
			s.mu.Lock()
			s.lastActivity = s.d.clock.Now()
			if delegation != nil && kind != "instructions" {
				s.answered[*delegation] = true
			}
			s.mu.Unlock()
			return 200, map[string]any{"ok": true}
		}
		if e["code"] == "not_active" {
			return notActive()
		}
		return 200, map[string]any{"ok": false, "error": map[string]any{"code": e["code"], "message": e["message"]}}
	case <-s.ctx.Done():
		return notActive()
	case <-ctx.Done():
		return 200, map[string]any{"ok": false, "error": map[string]any{"code": "timeout", "message": "append acknowledgement timed out"}}
	case <-s.d.clock.After(5 * time.Second):
		return 200, map[string]any{"ok": false, "error": map[string]any{"code": "timeout", "message": "append acknowledgement timed out"}}
	}
}
